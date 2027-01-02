# Stack attributes

How jgroups-rs reads the attributes of a stack configuration, and which of them do something.

## As JGroups reads them

- `${name:default}` and `${first,second:default}` are looked up in the application's properties
  (`ProtocolStack::from_xml_with_properties`), then in the environment. A variable with no value and no default
  disappears, and an attribute left empty by that is not set.
- Sizes take `k`, `m` and `g` (powers of ten); times take `ms`, `s`, `m`, `h` and `d`.
- A name JGroups 5.3.16 does not have, and a value it cannot convert, are refused.
- `jgroups.bind_addr` and `jgroups.external_addr` override the configuration. `jgroups.bind_port` and
  `jgroups.external_port` apply only where the configuration leaves the attribute out: this is what JGroups 5.3.16
  does. Each is taken from the application's properties, then from the environment.

`ProtocolStack::effective_attributes` returns what a channel will read.

## TLS

Any `tls.*` attribute of `TCP` other than `tls.enabled="false"` is refused: TLS is given to the channel as a socket
factory, and a setting that would be ignored is not accepted.

## Attributes that do something

The rest of a protocol's attributes are checked and then ignored. Those under
[behaviour of JGroups that is not ported](#ignored-behaviour-of-jgroups-that-is-not-ported) are recorded at warn level,
with the protocol and the attribute, when a channel first connects; the others are not.

| Protocol | Attributes that act |
|---|---|
| every protocol | `id` |
| `TCP` | `bind_addr`, `bind_port`, `port_range`, `external_addr`, `external_port`, `sock_conn_timeout`, `tcp_nodelay`, `send_buf_size`, `recv_buf_size`, `linger`, `max_length`, `log_accept_error`, `use_acks`, `peer_addr_read_timeout`, `rtt.enabled`, `rtt.oob`, `logical_addr_cache_max_size`, `logical_addr_cache_expiration`, `logical_addr_cache_reaper_interval`, `bundler_type`, `bundler.max_size`, which `frag_size` is checked against too, `bundler.capacity`, `bundler.drop_when_full`, `non_blocking_sends`, `max_send_queue` |
| `SHARED_LOOPBACK` | `bundler.max_size`, for the check of `frag_size` |
| `TCPPING` | `initial_hosts`, `initial_hosts_file`, `port_range`, `max_dynamic_hosts`, `num_discovery_runs`, `break_on_coord_rsp`, `return_entire_cache`, `max_rank_to_reply`, `send_cache_on_join`, `stagger_timeout`, `discovery_rsp_expiry_time`, `max_members_in_discovery_request` |
| `DNS_PING` | `dns_query`, `dns_record_type`, `dns_address`, `probe_transport_ports`, `num_discovery_runs`, `break_on_coord_rsp`, `return_entire_cache`, `max_rank_to_reply`, `send_cache_on_join`, `stagger_timeout`, `discovery_rsp_expiry_time`, `max_members_in_discovery_request` |
| `FILE_PING` | `location`, `num_discovery_runs`, `break_on_coord_rsp`, `return_entire_cache`, `max_rank_to_reply`, `send_cache_on_join`, `remove_all_data_on_view_change`, `remove_old_coords_on_view_change`, `update_store_on_view_change`, `write_data_on_find`, `register_shutdown_hook`, `info_writer_max_writes_after_view`, `info_writer_sleep_time`, `stagger_timeout` |
| `JDBC_PING2` | those of `FILE_PING`, `connection_driver`, `connection_url`, `connection_username`, `connection_password`, `call_insert_sp`, `insert_sp` and the `*_sql` statements |
| `MERGE3` | `min_interval`, `max_interval`, `check_interval`, `max_participants_in_merge` |
| `FD_SOCK2` | `bind_addr`, `external_addr`, `external_port`, `offset`, `port_range`, `min_port`, `max_port`, `client_bind_port`, `connect_timeout`, `suspect_msg_interval`, `linger` |
| `FD_ALL3` | `timeout`, `interval` |
| `VERIFY_SUSPECT2` | `timeout`, `num_msgs`, `use_mcast_rsps` |
| `NAKACK2` | `xmit_interval`, `max_xmit_req_size`, `resend_last_seqno`, `resend_last_seqno_max_times`, `discard_delivered_msgs`, `xmit_from_random_member` |
| `UNICAST3` | `ack_threshold`, `xmit_interval`, `xmits_enabled`, `max_xmit_req_size`, `max_retransmit_time`, `sync_min_interval`, `conn_expiry_timeout`, `conn_close_timeout` |
| `STABLE` | `desired_avg_gossip`, `max_bytes` |
| `GMS` | `join_timeout`, `leave_timeout`, `max_join_attempts`, `all_clients_retry_timeout`, `merge_timeout`, `view_ack_collection_timeout`, `use_delta_views` |
| `UFC`, `MFC` | `max_credits`, `min_credits`, `min_threshold`, `max_block_time` |
| `FRAG2`, `FRAG4` | `frag_size` |
| `RED` | `enabled`, `min_threshold`, `max_threshold`, `weight_factor` |

`FD_SOCK2`'s `external_addr` and `external_port` work as `TCP`'s do: they are what its server tells its peers. Members
find each other's failure-detection port from the address the transport advertises. Without a `bind_addr` of its own
the server listens on every address, as JGroups does, and tells its peers the one `TCP` is bound to (JGroups tells them
none). Keycloak's and Infinispan's stacks set no `bind_addr` on `FD_SOCK2`, and `jgroups.bind_addr` binds it as it
binds `TCP`.

### Several interfaces

On a host with several addresses of the kind a `bind_addr` asks for, or with none given, this crate binds the first one
the system lists; JGroups takes one in the hash order of a Java set, which is not emulated. Name the address where it
matters.

### Sending over `TCP`

JGroups's default bundler has one queue and one thread for all destinations. Here each peer has a queue of its own:
what waits for a peer leaves together, in frames of `bundler.max_size` bytes of messages at most, and a message that
finds nothing waiting leaves at once. A peer that reads slowly holds back only what is for it.

| Attribute | What it does |
|---|---|
| `bundler_type` | With `no-bundler` or `async-no-bundler` each message leaves in a frame of its own. The other bundlers of JGroups are all this one; a class name is accepted and means this one too; another name is refused |
| `bundler.capacity` | How many messages may wait for one peer, 16384 unless set. They never take more than about 1 MiB |
| `bundler.drop_when_full` | `"true"` drops a message for a peer whose queue is full, for retransmission to bring. **JGroups does so by default; here sending waits unless this is set** |
| `non_blocking_sends`, `max_send_queue` | With `non_blocking_sends="true"`, a message for a peer with `max_send_queue` frames waiting (128 unless set) is dropped |

`SHARED_LOOPBACK` has no queue: there these attributes other than `bundler.max_size` are ignored.

### `UNICAST3.ack_threshold`

As in JGroups, the default is 100: a batch of at least that many messages is acknowledged at once, and fewer, or a message
on its own, at the next `xmit_interval` tick or when the channel leaves. A sender therefore keeps what it sent for up
to that long. `ack_threshold="1"` acknowledges everything at once.

## Ignored: no difference to an application

| Attribute | Why it has no effect |
|---|---|
| `thread_pool.*`, `async_executor.*`, `use_virtual_threads`, `thread_naming_pattern`, `time_service_interval`, `loopback_separate_thread`, `loopback_copy` | Java threads and copies; the crate's tasks run on tokio |
| `buffered_input_stream_size`, `buffered_output_stream_size` | the buffers of Java's streams |
| `diag.*` | JGroups's diagnostics server is not ported: nothing listens. `diag.enabled="true"` is recorded at warn level |
| `stats`, `msg_stats.enabled`, `rtt.num_reqs`, `rtt.size`, `rtt.timeout`, `num_prev_mbrs`, `num_prev_views` | what JMX shows and starts |
| `level`, `log_*` other than `TCP.log_accept_error`, `suppress_time_*`, `print_local_addr`, `print_physical_addrs`, `print_view_details` | what Java logs and prints |
| `ergonomics`, `policies`, `after_creation_hook`, `local_transport_class`, `msg_factory_class`, `datasource_injecter_class` | Java classes and hooks |
| `xmit_table_*` | the layout of Java's retransmission table |
| `NAKACK2.use_mcast_xmit`, `use_mcast_xmit_req` | `TCP` has no multicast |
| `UNICAST3.loopback` | a message to oneself never goes down the stack here |
| `max_batch_size` of `NAKACK2` and `UNICAST3` | how many delivered messages Java passes up in one batch; only an application's `up_batch` could tell |
| `GMS.max_leave_attempts` | JGroups 5.3.16 does not read it either |
| `GMS.use_flush_if_present` | `FLUSH` is not ported |
| `FILE_PING.max_members_in_discovery_request` | `FILE_PING` reads its store: it sends no discovery request |
| `TCP.receive_interfaces`, `receive_on_all_interfaces` | for multicast sockets; JGroups's `TCP` does not read them |
| `NAKACK2.max_rebroadcast_timeout` | how long a flush waits for the missing messages; `FLUSH` is not ported |
| `async_discovery`, `async_discovery_use_separate_thread_per_request`, `use_disk_cache` | how Java runs a discovery; there is no persistent cache |

## Ignored: behaviour of JGroups that is not ported

| Attribute | What JGroups does with it |
|---|---|
| `TCP.conn_expire_time`, `reaper_interval` | closes connections idle for that long |
| `TCP.client_bind_addr`, `client_bind_port`, `defer_client_bind_addr` | the local address of an outgoing connection |
| `TCP.message_processing_policy` | a class that decides which thread delivers a message |
| `TCP.who_has_cache_timeout` | how often the address of a member is asked for |
| `NAKACK2.become_server_queue_size` | how many multicasts are kept while joining |
| `GMS.membership_change_policy` | a class that orders the members of a view |
| `FILE_PING.discovery_rsp_expiry_time` | how long a discovery takes answers |
| `DNS_PING.dns_context_factory` | the Java class that does the DNS queries |
| `JDBC_PING2.datasource_jndi_name` | a Java data source; not recorded, the application brings `JDBC_PING2` |

## What a protocol sends itself

A message that a ported protocol sends on its own, such as a retransmission or an acknowledgement of `NAKACK2` or
`UNICAST3`, goes to the transport. In JGroups it goes down through the protocols below the one that sends it, so a
`UFC` or `MFC` below `NAKACK2` or `UNICAST3` charges a retransmission to the sender's credits there and not here.
No stack that Infinispan 15.0.19 or Keycloak 26.5.3 ships is ordered that way: in all of them `UFC` and `MFC` are
above `NAKACK2`, `UNICAST3`, `STABLE` and `GMS`.
