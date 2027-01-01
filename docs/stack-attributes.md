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

## Attributes of `TCP` that do something

`bind_addr`, `bind_port`, `port_range`, `external_addr`, `external_port`, `sock_conn_timeout`, `tcp_nodelay`,
`send_buf_size`, `recv_buf_size`,
`linger`, `use_acks`, `peer_addr_read_timeout`, `rtt.enabled`, `rtt.oob`, and `bundler.max_size`, which `frag_size` is checked
against.

## Accepted without effect

Every other attribute of a supported protocol is checked and then ignored. Those Infinispan's `tcp` stack sets:

| Attribute | Why it has no effect |
|---|---|
| `thread_pool.*`, `use_virtual_threads`, `thread_naming_pattern` | Java threads; the crate's tasks run on tokio |
| `bundler_type`, `non_blocking_sends` | Java's sender queues; a message is written by the task that sends it. A bundler name JGroups does not know is refused, a class name is accepted |
| `diag.*` | JGroups's diagnostics server is not ported: nothing listens |
| `use_mcast_xmit` | `TCP` has no multicast |
| `xmit_table_num_rows`, `xmit_table_msgs_per_row`, `xmit_table_max_compaction_time` | the layout of Java's retransmission table |
| `print_local_addr` | Java prints it to standard output |

Other attributes without effect may be behaviour of JGroups that is not ported: read the protocol's settings type (for
example `GmsConfig`) for what it reads. `FD_SOCK2`'s `linger` is one of them.

`FD_SOCK2`'s `external_addr` and `external_port` work as `TCP`'s do: they are what its server tells its peers. Members
find each other's failure-detection port from the address the transport advertises.
