#include "postgres.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#include "miscadmin.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/waiteventset.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#include "dns.h"
#include "guc.h"
#include "shmem.h"
#include "transport.h"

#define PG_RAFT_CONN_BUF_SIZE (64 * 1024)
#define PG_RAFT_MAX_INBOUND (PG_RAFT_MAX_PEERS * 2)
#define PG_RAFT_BACKOFF_INITIAL_MS 200
#define PG_RAFT_BACKOFF_MAX_MS 2000
#define PG_RAFT_LISTEN_BACKLOG 32
#define PG_RAFT_DNS_PORT 53u
#define PG_RAFT_DNS_TIMEOUT_MS 300
#define PG_RAFT_MAX_CACHED_FAILURES 3

typedef enum PgRaftConnState
{
	PG_RAFT_CONN_DISCONNECTED = 0,
	PG_RAFT_CONN_CONNECTING,
	PG_RAFT_CONN_CONNECTED
} PgRaftConnState;

typedef enum PgRaftEventKind
{
	PG_RAFT_EV_LISTEN = 1,
	PG_RAFT_EV_OUTBOUND,
	PG_RAFT_EV_INBOUND,
	PG_RAFT_EV_DNS,
	PG_RAFT_EV_EXTRA
} PgRaftEventKind;

typedef struct PgRaftEventTag
{
	PgRaftEventKind kind;
	int			index;
} PgRaftEventTag;

typedef struct PgRaftConn
{
	int			fd;
	PgRaftConnState state;
	int			peer_id;
	int64_t		last_rx_ms;
	uint8_t		rx_buf[PG_RAFT_CONN_BUF_SIZE];
	size_t		rx_len;
	uint8_t		tx_buf[PG_RAFT_CONN_BUF_SIZE];
	size_t		tx_len;
} PgRaftConn;

typedef struct PgRaftPeerConn
{
	PgRaftPeerConfig config;
	PgRaftConn	out_conn;
	bool		has_cached_addr;
	struct in_addr cached_addr;
	int			connect_failures;
	int			dns_fd;
	uint16_t	dns_txid;
	int64_t		dns_deadline_ms;
	int			backoff_ms;
	int64_t		next_connect_ms;
	int64_t		last_seen_ms;
	int64_t		last_ping_ms;
	bool		connected;
} PgRaftPeerConn;

struct PgRaftTransport
{
	int			self_id;
	int			listen_fd;
	int			peer_count;
	uint16_t	dns_txid_seq;
	PgRaftPeerConn peers[PG_RAFT_MAX_PEERS];
	PgRaftConn	inbound[PG_RAFT_MAX_INBOUND];
	PgRaftFrameCallback on_frame;
	void	   *cb_ctx;

	WaitEventSet *wes;
	bool		wes_dirty;
	int			extra_fd;
	PgRaftExtraFdCallback extra_cb;
	void	   *extra_ctx;
	PgRaftEventTag listen_tag;
	PgRaftEventTag extra_tag;
	PgRaftEventTag out_tags[PG_RAFT_MAX_PEERS];
	PgRaftEventTag in_tags[PG_RAFT_MAX_INBOUND];
	PgRaftEventTag dns_tags[PG_RAFT_MAX_PEERS];
};

int64_t
pg_raft_monotonic_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (int64_t) ts.tv_sec * 1000 + (int64_t) (ts.tv_nsec / 1000000);
}

static bool
set_socket_nonblocking(int fd)
{
	int			flags = fcntl(fd, F_GETFL, 0);

	if (flags < 0)
		return false;

	return fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

static void
configure_tcp_socket(int fd)
{
	int			one = 1;

	(void) setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
	(void) setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof(one));
}

static void
conn_reset(PgRaftConn *conn)
{
	if (conn->fd >= 0)
	{
		close(conn->fd);
		conn->fd = -1;
	}
	conn->state = PG_RAFT_CONN_DISCONNECTED;
	conn->peer_id = 0;
	conn->last_rx_ms = 0;
	conn->rx_len = 0;
	conn->tx_len = 0;
}

static void
dns_reset(PgRaftTransport *t, PgRaftPeerConn *p)
{
	if (p->dns_fd >= 0)
	{
		close(p->dns_fd);
		p->dns_fd = -1;
		p->dns_deadline_ms = 0;
		t->wes_dirty = true;
	}
}

static PgRaftPeerConn *
find_peer(PgRaftTransport *t, int node_id)
{
	for (int i = 0; i < t->peer_count; i++)
	{
		if (t->peers[i].config.node_id == node_id)
			return &t->peers[i];
	}
	return NULL;
}

static bool
peer_has_any_socket(PgRaftTransport *t, int node_id)
{
	PgRaftPeerConn *p = find_peer(t, node_id);

	if (p != NULL && p->out_conn.state == PG_RAFT_CONN_CONNECTED)
		return true;

	for (int i = 0; i < PG_RAFT_MAX_INBOUND; i++)
	{
		if (t->inbound[i].state == PG_RAFT_CONN_CONNECTED &&
			t->inbound[i].peer_id == node_id)
			return true;
	}

	return false;
}

static void
mark_peer_disconnected(PgRaftTransport *t, PgRaftPeerConn *p)
{
	if (p == NULL)
		return;

	if (p->connected)
	{
		p->connected = false;
		pg_raft_shmem_update_peer(p->config.node_id, false, false, 0, false, false);
		ereport(LOG, (errmsg("pg_raft: peer %d disconnected", p->config.node_id)));
	}
}

static void
schedule_backoff(PgRaftPeerConn *p, int64_t now_ms)
{
	p->next_connect_ms = now_ms + p->backoff_ms;
	if (p->backoff_ms < PG_RAFT_BACKOFF_MAX_MS)
	{
		p->backoff_ms *= 2;
		if (p->backoff_ms > PG_RAFT_BACKOFF_MAX_MS)
			p->backoff_ms = PG_RAFT_BACKOFF_MAX_MS;
	}
}

static bool
conn_enqueue_frame(PgRaftTransport *t,
				   PgRaftConn *conn,
				   PgRaftFrameType type,
				   uint64_t term,
				   const uint8_t *payload,
				   uint32_t payload_len)
{
	PgRaftFrameHeader hdr;
	size_t		encoded_len = 0;
	bool		was_empty;

	if (conn->state != PG_RAFT_CONN_CONNECTED)
		return false;

	hdr.version = PG_RAFT_FRAME_VERSION;
	hdr.type = type;
	hdr.length = payload_len;
	hdr.sender_id = t->self_id;
	hdr.term = term;

	if (!pg_raft_frame_encode(&hdr, payload,
							  conn->tx_buf + conn->tx_len,
							  sizeof(conn->tx_buf) - conn->tx_len,
							  &encoded_len))
		return false;

	was_empty = (conn->tx_len == 0);
	conn->tx_len += encoded_len;
	if (was_empty)
		t->wes_dirty = true;

	if (conn->peer_id > 0)
		pg_raft_shmem_update_peer(conn->peer_id, true, false, 0, true, false);

	return true;
}

static void
close_outbound(PgRaftTransport *t, PgRaftPeerConn *p, int64_t now_ms)
{
	conn_reset(&p->out_conn);
	t->wes_dirty = true;

	p->connect_failures++;
	if (p->connect_failures >= PG_RAFT_MAX_CACHED_FAILURES)
	{
		p->has_cached_addr = false;
		p->connect_failures = 0;
	}

	schedule_backoff(p, now_ms);

	if (!peer_has_any_socket(t, p->config.node_id))
		mark_peer_disconnected(t, p);
}

static void
close_inbound(PgRaftTransport *t, PgRaftConn *conn)
{
	int			peer_id = conn->peer_id;

	conn_reset(conn);
	t->wes_dirty = true;

	if (peer_id > 0 && !peer_has_any_socket(t, peer_id))
		mark_peer_disconnected(t, find_peer(t, peer_id));
}

static void
close_all_peer_sockets(PgRaftTransport *t, PgRaftPeerConn *p, int64_t now_ms)
{
	for (int i = 0; i < PG_RAFT_MAX_INBOUND; i++)
	{
		if (t->inbound[i].fd >= 0 && t->inbound[i].peer_id == p->config.node_id)
		{
			conn_reset(&t->inbound[i]);
			t->wes_dirty = true;
		}
	}

	if (p->out_conn.fd >= 0)
		close_outbound(t, p, now_ms);

	mark_peer_disconnected(t, p);
}

static int
create_listen_socket(int port)
{
	int			fd;
	int			one = 1;
	struct sockaddr_in addr;

	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0)
	{
		ereport(WARNING, (errmsg("pg_raft: socket() failed: %m")));
		return -1;
	}

	(void) setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
	if (!set_socket_nonblocking(fd))
	{
		close(fd);
		return -1;
	}

	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_addr.s_addr = htonl(INADDR_ANY);
	addr.sin_port = htons((uint16_t) port);

	if (bind(fd, (struct sockaddr *) &addr, sizeof(addr)) < 0)
	{
		ereport(WARNING, (errmsg("pg_raft: bind(port=%d) failed: %m", port)));
		close(fd);
		return -1;
	}

	if (listen(fd, PG_RAFT_LISTEN_BACKLOG) < 0)
	{
		ereport(WARNING, (errmsg("pg_raft: listen(port=%d) failed: %m", port)));
		close(fd);
		return -1;
	}

	return fd;
}

static void
connect_to_addr(PgRaftTransport *t, PgRaftPeerConn *p, struct in_addr ip, int64_t now_ms)
{
	struct sockaddr_in addr;
	int			fd;
	int			rc;

	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0)
	{
		close_outbound(t, p, now_ms);
		return;
	}

	if (!set_socket_nonblocking(fd))
	{
		close(fd);
		close_outbound(t, p, now_ms);
		return;
	}

	configure_tcp_socket(fd);

	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_addr = ip;
	addr.sin_port = htons((uint16_t) p->config.port);

	rc = connect(fd, (struct sockaddr *) &addr, sizeof(addr));
	if (rc == 0)
	{
		p->out_conn.fd = fd;
		p->out_conn.state = PG_RAFT_CONN_CONNECTED;
		p->out_conn.peer_id = p->config.node_id;
		p->out_conn.last_rx_ms = now_ms;
		p->backoff_ms = PG_RAFT_BACKOFF_INITIAL_MS;
		p->connect_failures = 0;
		p->last_ping_ms = now_ms;
		t->wes_dirty = true;
		(void) conn_enqueue_frame(t, &p->out_conn, PG_RAFT_FRAME_PING, 0, NULL, 0);
		return;
	}

	if (errno == EINPROGRESS)
	{
		p->out_conn.fd = fd;
		p->out_conn.state = PG_RAFT_CONN_CONNECTING;
		p->out_conn.peer_id = p->config.node_id;
		t->wes_dirty = true;
		return;
	}

	close(fd);
	close_outbound(t, p, now_ms);
}

static void
start_async_dns_lookup(PgRaftTransport *t, PgRaftPeerConn *p, int64_t now_ms)
{
	struct in_addr ns;
	struct sockaddr_in ns_addr;
	uint8_t		pkt[256];
	size_t		pkt_len = 0;
	int			fd;

	if (!pg_raft_dns_read_nameserver(&ns))
	{
		schedule_backoff(p, now_ms);
		return;
	}

	t->dns_txid_seq++;
	if (t->dns_txid_seq == 0)
		t->dns_txid_seq = 1;
	p->dns_txid = t->dns_txid_seq;

	if (!pg_raft_dns_build_query(p->config.host, p->dns_txid, pkt, sizeof(pkt), &pkt_len))
	{
		schedule_backoff(p, now_ms);
		return;
	}

	fd = socket(AF_INET, SOCK_DGRAM, 0);
	if (fd < 0)
	{
		schedule_backoff(p, now_ms);
		return;
	}

	if (!set_socket_nonblocking(fd))
	{
		close(fd);
		schedule_backoff(p, now_ms);
		return;
	}

	memset(&ns_addr, 0, sizeof(ns_addr));
	ns_addr.sin_family = AF_INET;
	ns_addr.sin_addr = ns;
	ns_addr.sin_port = htons(PG_RAFT_DNS_PORT);

	if (sendto(fd, pkt, pkt_len, 0, (struct sockaddr *) &ns_addr, sizeof(ns_addr)) < 0)
	{
		close(fd);
		schedule_backoff(p, now_ms);
		return;
	}

	p->dns_fd = fd;
	p->dns_deadline_ms = now_ms + PG_RAFT_DNS_TIMEOUT_MS;
	t->wes_dirty = true;
}

static void
handle_dns_response(PgRaftTransport *t, PgRaftPeerConn *p, int64_t now_ms)
{
	uint8_t		buf[512];
	ssize_t		n;
	struct in_addr ip;

	if (p->dns_fd < 0)
		return;

	n = recv(p->dns_fd, buf, sizeof(buf), 0);
	dns_reset(t, p);

	if (n > 0 && pg_raft_dns_parse_response(buf, (size_t) n, p->dns_txid, &ip))
	{
		p->cached_addr = ip;
		p->has_cached_addr = true;
		p->connect_failures = 0;
		connect_to_addr(t, p, ip, now_ms);
		return;
	}

	schedule_backoff(p, now_ms);
}

static void
start_outbound_connect(PgRaftTransport *t, PgRaftPeerConn *p, int64_t now_ms)
{
	if (!p->has_cached_addr)
	{
		struct in_addr ip;

		if (pg_raft_dns_resolve_local(p->config.host, &ip))
		{
			p->cached_addr = ip;
			p->has_cached_addr = true;
		}
	}

	if (p->has_cached_addr)
	{
		connect_to_addr(t, p, p->cached_addr, now_ms);
		return;
	}

	if (p->dns_fd < 0)
		start_async_dns_lookup(t, p, now_ms);
}

static void
accept_inbound_connections(PgRaftTransport *t, int64_t now_ms)
{
	while (true)
	{
		int			cfd = accept(t->listen_fd, NULL, NULL);
		int			slot = -1;

		if (cfd < 0)
		{
			if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
				break;
			break;
		}

		if (!set_socket_nonblocking(cfd))
		{
			close(cfd);
			continue;
		}
		configure_tcp_socket(cfd);

		for (int i = 0; i < PG_RAFT_MAX_INBOUND; i++)
		{
			if (t->inbound[i].fd < 0)
			{
				slot = i;
				break;
			}
		}

		if (slot < 0)
		{
			int			oldest = 0;

			for (int i = 1; i < PG_RAFT_MAX_INBOUND; i++)
			{
				if (t->inbound[i].last_rx_ms < t->inbound[oldest].last_rx_ms)
					oldest = i;
			}
			close_inbound(t, &t->inbound[oldest]);
			slot = oldest;
		}

		t->inbound[slot].fd = cfd;
		t->inbound[slot].state = PG_RAFT_CONN_CONNECTED;
		t->inbound[slot].peer_id = 0;
		t->inbound[slot].last_rx_ms = now_ms;
		t->inbound[slot].rx_len = 0;
		t->inbound[slot].tx_len = 0;
		t->wes_dirty = true;
	}
}

static void
cache_peer_ip_from_socket(PgRaftPeerConn *peer, int fd)
{
	struct sockaddr_in sa;
	socklen_t	len = sizeof(sa);

	if (peer == NULL || fd < 0)
		return;

	if (getpeername(fd, (struct sockaddr *) &sa, &len) == 0 && sa.sin_family == AF_INET)
	{
		peer->cached_addr = sa.sin_addr;
		peer->has_cached_addr = true;
		peer->connect_failures = 0;
	}
}

static void
handle_decoded_frame(PgRaftTransport *t,
					 PgRaftConn *conn,
					 const PgRaftFrameHeader *hdr,
					 const uint8_t *payload,
					 int64_t now_ms)
{
	PgRaftPeerConn *peer = find_peer(t, hdr->sender_id);

	if (conn->peer_id == 0 && hdr->sender_id > 0)
	{
		conn->peer_id = hdr->sender_id;
		cache_peer_ip_from_socket(peer, conn->fd);
	}

	if (peer != NULL)
	{
		bool		was_connected = peer->connected;

		peer->last_seen_ms = now_ms;
		peer->connected = true;
		pg_raft_shmem_update_peer(peer->config.node_id, true, true,
								  GetCurrentTimestamp(), false, true);
		if (!was_connected)
			ereport(LOG, (errmsg("pg_raft: peer %d connected", peer->config.node_id)));
	}

	if (hdr->type == PG_RAFT_FRAME_PING)
	{
		(void) conn_enqueue_frame(t, conn, PG_RAFT_FRAME_PONG, hdr->term, NULL, 0);
		return;
	}

	if (hdr->type == PG_RAFT_FRAME_PONG)
		return;

	if (t->on_frame != NULL)
		t->on_frame(hdr->sender_id, hdr, payload, t->cb_ctx);
}

static bool
conn_handle_read(PgRaftTransport *t, PgRaftConn *conn, int64_t now_ms)
{
	while (true)
	{
		ssize_t		n;

		if (conn->rx_len >= sizeof(conn->rx_buf))
			return false;

		n = recv(conn->fd, conn->rx_buf + conn->rx_len,
				 sizeof(conn->rx_buf) - conn->rx_len, 0);
		if (n < 0)
		{
			if (errno == EAGAIN || errno == EWOULDBLOCK)
				break;
			if (errno == EINTR)
				continue;
			return false;
		}
		if (n == 0)
			return false;

		conn->rx_len += (size_t) n;
		conn->last_rx_ms = now_ms;

		while (conn->rx_len > 0)
		{
			PgRaftFrameHeader hdr;
			const uint8_t *payload = NULL;
			size_t		consumed = 0;
			PgRaftFrameDecodeStatus st;

			st = pg_raft_frame_decode(conn->rx_buf, conn->rx_len,
									  &hdr, &payload, &consumed);
			if (st == PG_RAFT_DECODE_INCOMPLETE)
				break;
			if (st != PG_RAFT_DECODE_OK)
				return false;

			handle_decoded_frame(t, conn, &hdr, payload, now_ms);

			if (consumed < conn->rx_len)
				memmove(conn->rx_buf, conn->rx_buf + consumed, conn->rx_len - consumed);
			conn->rx_len -= consumed;
		}
	}

	return true;
}

static bool
conn_handle_write(PgRaftTransport *t, PgRaftConn *conn)
{
	while (conn->tx_len > 0)
	{
		ssize_t		n = send(conn->fd, conn->tx_buf, conn->tx_len, MSG_NOSIGNAL);

		if (n < 0)
		{
			if (errno == EAGAIN || errno == EWOULDBLOCK)
				break;
			if (errno == EINTR)
				continue;
			return false;
		}

		if ((size_t) n < conn->tx_len)
			memmove(conn->tx_buf, conn->tx_buf + n, conn->tx_len - (size_t) n);
		conn->tx_len -= (size_t) n;
	}

	if (conn->tx_len == 0)
		t->wes_dirty = true;

	return true;
}

static void
finish_outbound_connect(PgRaftTransport *t, PgRaftPeerConn *p, int64_t now_ms)
{
	int			so_err = 0;
	socklen_t	len = sizeof(so_err);

	if (getsockopt(p->out_conn.fd, SOL_SOCKET, SO_ERROR, &so_err, &len) < 0 || so_err != 0)
	{
		close_outbound(t, p, now_ms);
		return;
	}

	p->out_conn.state = PG_RAFT_CONN_CONNECTED;
	p->out_conn.last_rx_ms = now_ms;
	p->backoff_ms = PG_RAFT_BACKOFF_INITIAL_MS;
	p->connect_failures = 0;
	p->last_ping_ms = now_ms;
	t->wes_dirty = true;
	(void) conn_enqueue_frame(t, &p->out_conn, PG_RAFT_FRAME_PING, 0, NULL, 0);
}

static void
rebuild_wait_event_set(PgRaftTransport *t)
{
	int			max_events = 4 + (PG_RAFT_MAX_PEERS * 2) + PG_RAFT_MAX_INBOUND;

	if (t->wes != NULL)
	{
		FreeWaitEventSet(t->wes);
		t->wes = NULL;
	}

	t->wes = CreateWaitEventSet(NULL, max_events);
	AddWaitEventToSet(t->wes, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
	AddWaitEventToSet(t->wes, WL_POSTMASTER_DEATH, PGINVALID_SOCKET, NULL, NULL);

	if (t->listen_fd >= 0)
	{
		t->listen_tag.kind = PG_RAFT_EV_LISTEN;
		t->listen_tag.index = 0;
		AddWaitEventToSet(t->wes, WL_SOCKET_READABLE, t->listen_fd, NULL, &t->listen_tag);
	}

	if (t->extra_fd >= 0)
	{
		t->extra_tag.kind = PG_RAFT_EV_EXTRA;
		t->extra_tag.index = 0;
		AddWaitEventToSet(t->wes, WL_SOCKET_READABLE, t->extra_fd, NULL, &t->extra_tag);
	}

	for (int i = 0; i < t->peer_count; i++)
	{
		PgRaftConn *c = &t->peers[i].out_conn;
		uint32		ev = 0;

		if (t->peers[i].dns_fd >= 0)
		{
			t->dns_tags[i].kind = PG_RAFT_EV_DNS;
			t->dns_tags[i].index = i;
			AddWaitEventToSet(t->wes, WL_SOCKET_READABLE, t->peers[i].dns_fd, NULL, &t->dns_tags[i]);
		}

		if (c->fd < 0)
			continue;

		if (c->state == PG_RAFT_CONN_CONNECTING)
			ev = WL_SOCKET_WRITEABLE;
		else if (c->state == PG_RAFT_CONN_CONNECTED)
			ev = WL_SOCKET_READABLE | (c->tx_len > 0 ? WL_SOCKET_WRITEABLE : 0);

		if (ev != 0)
		{
			t->out_tags[i].kind = PG_RAFT_EV_OUTBOUND;
			t->out_tags[i].index = i;
			AddWaitEventToSet(t->wes, ev, c->fd, NULL, &t->out_tags[i]);
		}
	}

	for (int i = 0; i < PG_RAFT_MAX_INBOUND; i++)
	{
		PgRaftConn *c = &t->inbound[i];
		uint32		ev;

		if (c->fd < 0 || c->state != PG_RAFT_CONN_CONNECTED)
			continue;

		ev = WL_SOCKET_READABLE | (c->tx_len > 0 ? WL_SOCKET_WRITEABLE : 0);
		t->in_tags[i].kind = PG_RAFT_EV_INBOUND;
		t->in_tags[i].index = i;
		AddWaitEventToSet(t->wes, ev, c->fd, NULL, &t->in_tags[i]);
	}

	t->wes_dirty = false;
}

static void
maintain_peers(PgRaftTransport *t, int64_t now_ms)
{
	int64_t		timeout_ms = pg_raft_election_timeout_ms;

	if (timeout_ms < (int64_t) pg_raft_heartbeat_ms * 4)
		timeout_ms = (int64_t) pg_raft_heartbeat_ms * 4;

	for (int i = 0; i < t->peer_count; i++)
	{
		PgRaftPeerConn *p = &t->peers[i];

		if (p->config.node_id == t->self_id)
			continue;

		if (p->dns_fd >= 0 && now_ms >= p->dns_deadline_ms)
		{
			dns_reset(t, p);
			schedule_backoff(p, now_ms);
		}

		if (p->out_conn.state == PG_RAFT_CONN_DISCONNECTED &&
			p->dns_fd < 0 &&
			now_ms >= p->next_connect_ms)
		{
			start_outbound_connect(t, p, now_ms);
		}

		if (p->out_conn.state == PG_RAFT_CONN_CONNECTED &&
			now_ms - p->last_ping_ms >= pg_raft_heartbeat_ms)
		{
			p->last_ping_ms = now_ms;
			(void) conn_enqueue_frame(t, &p->out_conn, PG_RAFT_FRAME_PING, 0, NULL, 0);
		}

		if (p->connected && (now_ms - p->last_seen_ms) >= timeout_ms)
			close_all_peer_sockets(t, p, now_ms);
	}
}

PgRaftTransport *
pg_raft_transport_create(int self_id,
						 int listen_port,
						 const PgRaftPeerConfig *peers,
						 int peer_count,
						 PgRaftFrameCallback on_frame,
						 void *cb_ctx)
{
	PgRaftTransport *t;

	t = calloc(1, sizeof(PgRaftTransport));
	if (t == NULL)
		return NULL;

	t->self_id = self_id;
	t->listen_fd = -1;
	t->extra_fd = -1;
	t->peer_count = (peer_count > PG_RAFT_MAX_PEERS) ? PG_RAFT_MAX_PEERS : peer_count;
	t->dns_txid_seq = (uint16_t) (self_id * 100);
	t->on_frame = on_frame;
	t->cb_ctx = cb_ctx;
	t->wes_dirty = true;

	for (int i = 0; i < PG_RAFT_MAX_PEERS; i++)
	{
		t->peers[i].out_conn.fd = -1;
		t->peers[i].dns_fd = -1;
		t->peers[i].backoff_ms = PG_RAFT_BACKOFF_INITIAL_MS;
	}

	for (int i = 0; i < PG_RAFT_MAX_INBOUND; i++)
		t->inbound[i].fd = -1;

	for (int i = 0; i < t->peer_count; i++)
	{
		t->peers[i].config = peers[i];
		if (peers[i].node_id == self_id)
			t->peers[i].connected = true;
	}

	if (listen_port > 0)
	{
		t->listen_fd = create_listen_socket(listen_port);
		if (t->listen_fd < 0)
		{
			pg_raft_transport_destroy(t);
			return NULL;
		}
	}

	return t;
}

void
pg_raft_transport_destroy(PgRaftTransport *t)
{
	if (t == NULL)
		return;

	if (t->wes != NULL)
	{
		FreeWaitEventSet(t->wes);
		t->wes = NULL;
	}

	if (t->listen_fd >= 0)
	{
		close(t->listen_fd);
		t->listen_fd = -1;
	}

	for (int i = 0; i < t->peer_count; i++)
	{
		dns_reset(t, &t->peers[i]);
		conn_reset(&t->peers[i].out_conn);
	}

	for (int i = 0; i < PG_RAFT_MAX_INBOUND; i++)
		conn_reset(&t->inbound[i]);

	free(t);
}

bool
pg_raft_transport_send(PgRaftTransport *t,
					   int dest_node_id,
					   PgRaftFrameType type,
					   uint64_t term,
					   const uint8_t *payload,
					   uint32_t payload_len)
{
	PgRaftPeerConn *p;

	if (t == NULL || dest_node_id == t->self_id)
		return false;

	p = find_peer(t, dest_node_id);
	if (p != NULL && p->out_conn.state == PG_RAFT_CONN_CONNECTED)
		return conn_enqueue_frame(t, &p->out_conn, type, term, payload, payload_len);

	for (int i = 0; i < PG_RAFT_MAX_INBOUND; i++)
	{
		if (t->inbound[i].state == PG_RAFT_CONN_CONNECTED &&
			t->inbound[i].peer_id == dest_node_id)
			return conn_enqueue_frame(t, &t->inbound[i], type, term, payload, payload_len);
	}

	return false;
}

void
pg_raft_transport_set_extra_fd(PgRaftTransport *t,
							   int fd,
							   PgRaftExtraFdCallback cb,
							   void *ctx)
{
	if (t == NULL)
		return;
	t->extra_fd = fd;
	t->extra_cb = cb;
	t->extra_ctx = ctx;
	t->wes_dirty = true;
}

void
pg_raft_transport_poll(PgRaftTransport *t, int timeout_ms)
{
	WaitEvent	events[64];
	int			nevents;
	int64_t		now_ms;

	if (t == NULL)
		return;

	now_ms = pg_raft_monotonic_ms();
	maintain_peers(t, now_ms);

	if (t->wes == NULL || t->wes_dirty)
		rebuild_wait_event_set(t);

	nevents = WaitEventSetWait(t->wes, timeout_ms, events, 64, PG_WAIT_EXTENSION);
	now_ms = pg_raft_monotonic_ms();

	for (int i = 0; i < nevents; i++)
	{
		WaitEvent  *ev = &events[i];
		PgRaftEventTag *tag = (PgRaftEventTag *) ev->user_data;

		if (ev->events & WL_POSTMASTER_DEATH)
			proc_exit(1);

		if (ev->events & WL_LATCH_SET)
		{
			ResetLatch(MyLatch);
			continue;
		}

		if (tag == NULL)
			continue;

		if (tag->kind == PG_RAFT_EV_LISTEN)
		{
			accept_inbound_connections(t, now_ms);
			continue;
		}

		if (tag->kind == PG_RAFT_EV_EXTRA)
		{
			if (t->extra_cb != NULL)
				t->extra_cb(t->extra_ctx);
			continue;
		}

		if (tag->kind == PG_RAFT_EV_DNS)
		{
			handle_dns_response(t, &t->peers[tag->index], now_ms);
			continue;
		}

		if (tag->kind == PG_RAFT_EV_OUTBOUND)
		{
			PgRaftPeerConn *p = &t->peers[tag->index];

			if (p->out_conn.fd < 0)
				continue;

			if (p->out_conn.state == PG_RAFT_CONN_CONNECTING)
			{
				finish_outbound_connect(t, p, now_ms);
				continue;
			}

			if ((ev->events & WL_SOCKET_WRITEABLE) &&
				!conn_handle_write(t, &p->out_conn))
			{
				close_outbound(t, p, now_ms);
				continue;
			}

			if ((ev->events & WL_SOCKET_READABLE) &&
				!conn_handle_read(t, &p->out_conn, now_ms))
			{
				close_outbound(t, p, now_ms);
				continue;
			}
			continue;
		}

		if (tag->kind == PG_RAFT_EV_INBOUND)
		{
			PgRaftConn *c = &t->inbound[tag->index];

			if (c->fd < 0)
				continue;

			if ((ev->events & WL_SOCKET_WRITEABLE) &&
				!conn_handle_write(t, c))
			{
				close_inbound(t, c);
				continue;
			}

			if ((ev->events & WL_SOCKET_READABLE) &&
				!conn_handle_read(t, c, now_ms))
			{
				close_inbound(t, c);
				continue;
			}
		}
	}
}
