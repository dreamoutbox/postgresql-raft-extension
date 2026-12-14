#ifndef PG_RAFT_TRANSPORT_H
#define PG_RAFT_TRANSPORT_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "frame.h"
#include "peer_config.h"
#include "pg_raft.h"

/* Callback invoked when a non-keepalive frame arrives from a peer. */
typedef void (*PgRaftFrameCallback) (int sender_id,
									 const PgRaftFrameHeader *hdr,
									 const uint8_t *payload,
									 void *ctx);

/* Opaque transport handle owned by the pg_raft background worker. */
typedef struct PgRaftTransport PgRaftTransport;

/*
 * Allocate and initialize the peer TCP transport, binding the listener port.
 *
 * Params:
 *   self_id     - local Raft node id.
 *   listen_port - TCP port to listen on (0 skips binding a listener).
 *   peers       - configured cluster peer list.
 *   peer_count  - number of entries in peers.
 *   on_frame    - callback for non-PING/PONG frames (may be NULL).
 *   cb_ctx      - opaque pointer passed to on_frame.
 *
 * Returns an initialized transport handle, or NULL on fatal bind failure.
 */
PgRaftTransport *pg_raft_transport_create(int self_id,
										  int listen_port,
										  const PgRaftPeerConfig *peers,
										  int peer_count,
										  PgRaftFrameCallback on_frame,
										  void *cb_ctx);

/*
 * Close all sockets and release resources held by the transport.
 */
void		pg_raft_transport_destroy(PgRaftTransport *t);

/*
 * Run one iteration of the WaitEventSet event loop, processing socket I/O,
 * reconnect backoff, PING/PONG keepalives, and peer liveness timeouts.
 *
 * Params:
 *   t          - transport handle.
 *   timeout_ms - maximum milliseconds to block waiting for events.
 */
void		pg_raft_transport_poll(PgRaftTransport *t, int timeout_ms);

/*
 * Queue a framed message for transmission to dest_node_id.
 *
 * Returns true if queued, false if peer is unknown, disconnected, or tx buffer full.
 */
bool		pg_raft_transport_send(PgRaftTransport *t,
								   int dest_node_id,
								   PgRaftFrameType type,
								   uint64_t term,
								   const uint8_t *payload,
								   uint32_t payload_len);

/* Callback invoked when an auxiliary registered fd becomes readable. */
typedef void (*PgRaftExtraFdCallback) (void *ctx);

/*
 * Register an optional extra readable socket fd (e.g. HTTP health listener)
 * into the transport WaitEventSet. Pass fd = -1 to clear.
 */
void		pg_raft_transport_set_extra_fd(PgRaftTransport *t,
										   int fd,
										   PgRaftExtraFdCallback cb,
										   void *ctx);

/*
 * Return current monotonic clock in milliseconds.
 */
int64_t		pg_raft_monotonic_ms(void);

#endif /* PG_RAFT_TRANSPORT_H */
