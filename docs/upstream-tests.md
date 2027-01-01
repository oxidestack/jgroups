# Upstream test inventory

JGroups 5.3.16.Final keeps its tests under `upstream/tests/`. This page lists every class there, says whether this port
owes it, and where it stands. A class is **in scope** when it exercises a protocol, transport or type that a Keycloak
26.5.3 `cache-stack` reaches (`jdbc-ping`, the default; `tcp`, `udp`, `kubernetes`, `jdbc-ping-udp`, `ec2`, `azure`,
`google`), or the wire. Every such stack runs RED, MERGE3, FD_SOCK2, FD_ALL3, VERIFY_SUSPECT2, NAKACK2, UNICAST3,
STABLE, GMS, UFC, MFC and FRAG4 over TCP or UDP, with one discovery protocol.

**State**, for a class in scope: `ported`, every method in scope runs here as upstream writes it; `adapted`, every one
runs, at least one of them differently (`tests/upstream_map.tsv` says how); `partial k/n`; `not yet`; `no test methods`
(a class that declares none: an empty one, or a subclass that only reruns its parent's).

## The tally

`make tally` runs `cargo test --all-features`, prints per class the methods in scope, ported, adapted, not yet, passed, failed and
skipped, with the totals, and fails on a test `tests/upstream_map.tsv` does not name. CI runs it on every push. It
needs the sources: `git submodule update --init upstream`.

- A new test gets a line in `tests/upstream_map.tsv`: `ported` or `adapted` with the upstream `Class#method`, or
  `own` for a test with no upstream original. `ported` means the same scenario and assertions; anything else is
  `adapted` and says what differs. A test that only shares a subject with an upstream method is `own`.
- `python3 tools/tally/tally.py --write-states` then rewrites the state column here.
- A method of a class in scope that this port does not owe goes into the last table, with its reason.

## junit-functional

| Class | Scope | State | Reason |
|---|---|---|---|
| `junit-functional/blocks/CacheTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/blocks/CounterTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/blocks/GroupRequestTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/blocks/LazyRemovalCacheTest` | in | adapted | type the transport reaches (timer, physical address cache) |
| `junit-functional/blocks/LockServiceDuplicateLockTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/blocks/LockServiceTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/blocks/LockServiceWithCentralLock2Test` | out | - | FORK: in no cache-stack value |
| `junit-functional/blocks/LockService_JGRP_2234_Test` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/blocks/RpcDispatcherTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/blocks/RpcLockingTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/blocks/UnicastRequestTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/protocols/ASYM_ENCRYPT_LeaveTest` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/ASYM_ENCRYPT_LeaveTestCbc` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/ASYM_ENCRYPT_LeaveTestKeyExchange` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/ASYM_ENCRYPT_LeaveTestKeyExchangeCbc` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/ASYM_ENCRYPT_Test` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/ASYM_ENCRYPT_TestCbc` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/ASYM_ENCRYPT_TestKeyExchange` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/ASYM_ENCRYPT_TestKeyExchangeCbc` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/AUTHTest` | out | - | protocol in no cache-stack value (AUTH, COMPRESS, INJECT_VIEW, RATE_LIMITER, UNBATCH, BARRIER, RSVP) |
| `junit-functional/protocols/COMPRESS_Test` | out | - | protocol in no cache-stack value (AUTH, COMPRESS, INJECT_VIEW, RATE_LIMITER, UNBATCH, BARRIER, RSVP) |
| `junit-functional/protocols/ENCRYPTKeystoreTest` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/ENCRYPTKeystoreTestCbc` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/EncryptTest` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/FD_SOCK2_Test` | in | adapted | FD_SOCK2 |
| `junit-functional/protocols/FILE_PING_Test` | in | adapted | FILE_PING, the base of JDBC_PING2 |
| `junit-functional/protocols/FlowControlUnitTest` | in | adapted | flow control: UFC, MFC |
| `junit-functional/protocols/GMS_MergeTest` | in | adapted | merge: MERGE3 and GMS |
| `junit-functional/protocols/INJECT_VIEWTest` | out | - | protocol in no cache-stack value (AUTH, COMPRESS, INJECT_VIEW, RATE_LIMITER, UNBATCH, BARRIER, RSVP) |
| `junit-functional/protocols/MFC_Test` | in | partial 1/3 | flow control: UFC, MFC |
| `junit-functional/protocols/NAKACK2_NoRetransmissionTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit-functional/protocols/NAKACK2_RetransmissionTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit-functional/protocols/NAKACK_Delivery_Test` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit-functional/protocols/NAKACK_REBROADCAST_Test` | out | - | `Event.REBROADCAST` is sent by `FLUSH` alone, in no cache-stack value |
| `junit-functional/protocols/NAKACK_RetransmitTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit-functional/protocols/NAKACK_SET_DIGEST_Test` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit-functional/protocols/NAKACK_StressTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit-functional/protocols/RATE_LIMITER_Test` | out | - | protocol in no cache-stack value (AUTH, COMPRESS, INJECT_VIEW, RATE_LIMITER, UNBATCH, BARRIER, RSVP) |
| `junit-functional/protocols/RED_Test` | in | adapted | RED |
| `junit-functional/protocols/SSL_KEY_EXCHANGE_ReloadTest` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/STABLE_Test` | in | adapted | STABLE |
| `junit-functional/protocols/SYM_ENCRYPT_Test` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/SYM_ENCRYPT_TestCbc` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `junit-functional/protocols/TCPPING_Test` | in | adapted | discovery responses and their cache |
| `junit-functional/protocols/TLSHelper` | out | - | shared base or helper of other classes, no test method of its own |
| `junit-functional/protocols/TLSTest` | in | adapted | TLS sockets through the socket factory |
| `junit-functional/protocols/UFC_Test` | in | adapted | flow control: UFC, MFC |
| `junit-functional/protocols/UNBATCH_Test` | out | - | protocol in no cache-stack value (AUTH, COMPRESS, INJECT_VIEW, RATE_LIMITER, UNBATCH, BARRIER, RSVP) |
| `junit-functional/protocols/UNICAST3_Test` | in | adapted | UNICAST3 delivery, connections and retransmission |
| `junit-functional/protocols/UNICAST_ConnectionTests` | in | not yet | UNICAST3 delivery, connections and retransmission |
| `junit-functional/protocols/UNICAST_ContentionTest` | in | not yet | UNICAST3 delivery, connections and retransmission |
| `junit-functional/protocols/UNICAST_DropFirstAndLastTest` | in | not yet | UNICAST3 delivery, connections and retransmission |
| `junit-functional/protocols/UNICAST_DroppedAckTest` | in | not yet | UNICAST3 delivery, connections and retransmission |
| `junit-functional/protocols/UNICAST_MessagesToSelfTest` | in | not yet | UNICAST3 delivery, connections and retransmission |
| `junit-functional/protocols/UNICAST_OOB_Test` | in | partial 2/6 | UNICAST3 delivery, connections and retransmission |
| `junit-functional/protocols/UNICAST_RetransmitTest` | in | not yet | UNICAST3 delivery, connections and retransmission |
| `junit-functional/protocols/VERIFY_SUSPECT_Test` | in | adapted | failure detection: VERIFY_SUSPECT2, FD_ALL3 |
| `junit-functional/protocols/dns/AddressedDNSResolverTest` | in | partial 2/3 | DNS_PING (the kubernetes stack) |
| `junit-functional/protocols/dns/DNSDiscoveryTester` | out | - | shared base or helper of other classes, no test method of its own |
| `junit-functional/protocols/dns/DNS_PINGTest` | in | adapted | DNS_PING (the kubernetes stack) |
| `junit-functional/protocols/dns/MockDNSResolverBuilder` | out | - | shared base or helper of other classes, no test method of its own |
| `junit-functional/protocols/dns/MockDirContext` | out | - | shared base or helper of other classes, no test method of its own |
| `junit-functional/tests/AckCollectorTest` | in | adapted | type of the membership protocols (view, view id, membership, digest) |
| `junit-functional/tests/AgeOutCacheTest` | in | adapted | type the transport reaches (timer, physical address cache) |
| `junit-functional/tests/AsciiStringTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/AverageTest` | out | - | JMX and statistics only read through it |
| `junit-functional/tests/BARRIERTest` | out | - | protocol in no cache-stack value (AUTH, COMPRESS, INJECT_VIEW, RATE_LIMITER, UNBATCH, BARRIER, RSVP) |
| `junit-functional/tests/BaseLeaveTest` | in | adapted | GMS: join, leave, view change |
| `junit-functional/tests/BatchMessageTest` | out | - | message types no ported protocol creates (BatchMessage, CompositeMessage, NioMessage, ObjectWrapperSerializable) |
| `junit-functional/tests/BitmapTest` | in | ported | failure detection: VERIFY_SUSPECT2, FD_ALL3 |
| `junit-functional/tests/BitsTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/BlockingInputStreamTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/BoundedListTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/BuffersTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/ByteArrayDataInputOutputStreamTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/ByteArrayTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/ByteBufferOutputStreamTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/ClassConfiguratorTest` | in | adapted | application protocols and headers, programmatic stacks |
| `junit-functional/tests/ClusterSplitLockTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/tests/CompositeMessageTest` | out | - | message types no ported protocol creates (BatchMessage, CompositeMessage, NioMessage, ObjectWrapperSerializable) |
| `junit-functional/tests/ConcurrentConnectTest` | in | adapted | TCP transport and its connections (BaseServer, TcpServer) |
| `junit-functional/tests/CondVarTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/ConfigTest` | in | adapted | XML configuration and property conversion |
| `junit-functional/tests/ConfiguratorTest` | in | adapted | XML configuration and property conversion |
| `junit-functional/tests/ConnectStressTest` | in | adapted | GMS: join, leave, view change |
| `junit-functional/tests/CreditMapTest` | in | ported | flow control: UFC, MFC |
| `junit-functional/tests/CreditTest` | in | adapted | flow control: UFC, MFC |
| `junit-functional/tests/CustomProtocolTest` | in | adapted | application protocols and headers, programmatic stacks |
| `junit-functional/tests/DelayerTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/DeltaViewTest` | in | adapted | GMS: join, leave, view change |
| `junit-functional/tests/DigestTest` | in | ported | type of the membership protocols (view, view id, membership, digest) |
| `junit-functional/tests/DiscoveryTest` | in | adapted | discovery responses and their cache |
| `junit-functional/tests/DrainTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/DynamicDiscardTest` | in | adapted | failure detection: VERIFY_SUSPECT2, FD_ALL3 |
| `junit-functional/tests/ExpiryCacheTest` | in | adapted | type the transport reaches (timer, physical address cache) |
| `junit-functional/tests/ExtendedUUIDTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/FCTest` | in | adapted | flow control: UFC, MFC |
| `junit-functional/tests/FalseSuspicionTest` | out | - | `FD_SOCK` and `VERIFY_SUSPECT`, in no cache-stack value (`FD_SOCK2` and `VERIFY_SUSPECT2` are the ones they run) |
| `junit-functional/tests/FastArrayTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/FixedSizeBitSetTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/ForkChannelTest` | out | - | FORK: in no cache-stack value |
| `junit-functional/tests/FragTest` | in | adapted | fragmentation: FRAG2, FRAG4 |
| `junit-functional/tests/FragmentedMessageTest` | in | adapted | fragmentation: FRAG2, FRAG4 |
| `junit-functional/tests/FrozenCoordinatorTest` | in | ported | GMS: join, leave, view change |
| `junit-functional/tests/HeadersResizeTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/HeadersTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/InetAddressChecksTest` | in | adapted | XML configuration and property conversion |
| `junit-functional/tests/IntHashMapTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/InterruptTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/IpAddressTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/JDBC_PING2_Test` | in | no test methods | JDBC_PING2; the class is empty in 5.3.16 |
| `junit-functional/tests/JmxTest` | out | - | JMX and statistics only read through it |
| `junit-functional/tests/LargeMergeTest` | in | adapted | merge: MERGE3 and GMS |
| `junit-functional/tests/LazyThreadFactoryTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/LeaveTest` | in | no test methods | GMS: join, leave, view change |
| `junit-functional/tests/LockServiceConcurrencyTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/tests/LongMessageTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/MembershipTest` | in | ported | type of the membership protocols (view, view id, membership, digest) |
| `junit-functional/tests/MergeTest2` | in | adapted | merge: MERGE3 and GMS |
| `junit-functional/tests/MergeTest3` | in | adapted | merge: MERGE3 and GMS |
| `junit-functional/tests/MergeTest4` | in | ported | merge: MERGE3 and GMS |
| `junit-functional/tests/MergeTest5` | in | adapted | merge: MERGE3 and GMS |
| `junit-functional/tests/MergeTest6` | in | adapted | merge: MERGE3 and GMS |
| `junit-functional/tests/MergerTest` | in | adapted | merge: MERGE3 and GMS |
| `junit-functional/tests/MessageBatchDrainTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/MessageBatchDrainTest2` | out | - | JVM threads and thread pools |
| `junit-functional/tests/MessageBatchTest` | in | adapted | message batches, which the transport passes up the stack |
| `junit-functional/tests/MessageCacheTest` | out | - | `MessageCache` only spares `UNICAST3` a retransmission: a message that arrives before its connection stays in the sender's window and is sent again until acknowledged |
| `junit-functional/tests/MessageDispatcherRSVPTest` | out | - | protocol in no cache-stack value (AUTH, COMPRESS, INJECT_VIEW, RATE_LIMITER, UNBATCH, BARRIER, RSVP) |
| `junit-functional/tests/MessageFactoryTest` | out | - | application message factory: the ports register headers and protocols, not message types |
| `junit-functional/tests/MessageSizeTest` | in | ported | wire: marshalled types and headers |
| `junit-functional/tests/MessageTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/MessageTestBase` | out | - | shared base or helper of other classes, no test method of its own |
| `junit-functional/tests/MethodCallTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/tests/MsgStatsTest` | out | - | JMX and statistics only read through it |
| `junit-functional/tests/NakackTest` | in | ported | NAKACK2 delivery, retransmission and digests |
| `junit-functional/tests/NakackUnitTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit-functional/tests/NioMessageTest` | out | - | message types no ported protocol creates (BatchMessage, CompositeMessage, NioMessage, ObjectWrapperSerializable) |
| `junit-functional/tests/NioServerTest` | out | - | TCP_NIO2: the cache-stack values run TCP or UDP |
| `junit-functional/tests/NioServerTest2` | out | - | TCP_NIO2: the cache-stack values run TCP or UDP |
| `junit-functional/tests/NonBlockingCreditMapTest` | out | - | NonBlockingCredit: only UFC_NB and MFC_NB use it, in no cache-stack value |
| `junit-functional/tests/NonBlockingCreditTest` | out | - | NonBlockingCredit: only UFC_NB and MFC_NB use it, in no cache-stack value |
| `junit-functional/tests/ObjectMessageTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/ObjectWrapperTest` | out | - | message types no ported protocol creates (BatchMessage, CompositeMessage, NioMessage, ObjectWrapperSerializable) |
| `junit-functional/tests/OrderingTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit-functional/tests/OwnerTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/PartialOutputStreamTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/ProgrammaticApiTest` | in | adapted | application protocols and headers, programmatic stacks |
| `junit-functional/tests/PromiseTest` | in | adapted | type the transport reaches (timer, physical address cache) |
| `junit-functional/tests/PropertyConvertersTest` | in | adapted | XML configuration and property conversion |
| `junit-functional/tests/ProtocolConfigurationTest` | in | adapted | XML configuration and property conversion |
| `junit-functional/tests/RSVPTest` | out | - | protocol in no cache-stack value (AUTH, COMPRESS, INJECT_VIEW, RATE_LIMITER, UNBATCH, BARRIER, RSVP) |
| `junit-functional/tests/ReceiverAdapterTest` | out | - | Java API adapter class |
| `junit-functional/tests/ReentrantLockTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/RelayRpcDispatcherTest` | out | - | RELAY: cross-site replication, in no cache-stack value |
| `junit-functional/tests/RelayTest` | out | - | RELAY: cross-site replication, in no cache-stack value |
| `junit-functional/tests/RelayTestAsym` | out | - | RELAY: cross-site replication, in no cache-stack value |
| `junit-functional/tests/RelayTests` | out | - | RELAY: cross-site replication, in no cache-stack value |
| `junit-functional/tests/RequestTableTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/tests/ResponseCollectorTaskTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/tests/ResponseCollectorTest` | in | adapted | type of the membership protocols (view, view id, membership, digest) |
| `junit-functional/tests/ResponsesTest` | in | adapted | discovery responses and their cache |
| `junit-functional/tests/RingBufferSeqnoTest` | out | - | RingBuffer and the ring bundlers: no cache stack configures them |
| `junit-functional/tests/RingBufferTest` | out | - | RingBuffer and the ring bundlers: no cache stack configures them |
| `junit-functional/tests/RingBundlerTest` | out | - | RingBuffer and the ring bundlers: no cache stack configures them |
| `junit-functional/tests/RingBundlerTestLockless` | out | - | RingBuffer and the ring bundlers: no cache stack configures them |
| `junit-functional/tests/RingBundlerTestLockless2` | out | - | RingBuffer and the ring bundlers: no cache stack configures them |
| `junit-functional/tests/RouterStubTest` | out | - | GossipRouter, TUNNEL, TCPGOSSIP: in no cache-stack value |
| `junit-functional/tests/RpcDispatcherAsyncInvocationTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/tests/RspListTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit-functional/tests/RunnerTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/SeqnoListTest` | in | ported | window and seqno types of NAKACK2 and UNICAST3 |
| `junit-functional/tests/ServerTests` | in | adapted | TCP transport and its connections (BaseServer, TcpServer) |
| `junit-functional/tests/ServerUnitTest` | in | adapted | TCP transport and its connections (BaseServer, TcpServer) |
| `junit-functional/tests/SetPropertyTest` | out | - | calls a Java setter on the transport of a running channel |
| `junit-functional/tests/SiteStatusTest` | out | - | RELAY: cross-site replication, in no cache-stack value |
| `junit-functional/tests/SiteUUIDTest` | out | - | RELAY: cross-site replication, in no cache-stack value |
| `junit-functional/tests/SizeBoundedQueueTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/SizeTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/StreamableTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/SuppressCacheTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/TableTest` | in | ported | window and seqno types of NAKACK2 and UNICAST3 |
| `junit-functional/tests/TcpServerTest` | in | adapted | TCP transport and its connections (BaseServer, TcpServer) |
| `junit-functional/tests/ThreadPoolIncreaseTest` | out | - | JVM threads and thread pools |
| `junit-functional/tests/TimeSchedulerTest` | in | adapted | type the transport reaches (timer, physical address cache) |
| `junit-functional/tests/TimeServiceTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/TupleTest` | out | - | Java container, stream and clock utilities with no observable behaviour |
| `junit-functional/tests/UnicastUnitTest` | in | partial 4/8 | UNICAST3 delivery, connections and retransmission |
| `junit-functional/tests/UtilTest` | in | adapted | XML configuration and property conversion |
| `junit-functional/tests/VersionTest` | in | adapted | wire: marshalled types and headers |
| `junit-functional/tests/ViewHandlerTest` | in | adapted | GMS: join, leave, view change |
| `junit-functional/tests/ViewIdTest` | in | ported | type of the membership protocols (view, view id, membership, digest) |
| `junit-functional/tests/ViewTest` | in | adapted | type of the membership protocols (view, view id, membership, digest) |
| `junit-functional/tests/XmlParseTest` | in | adapted | XML configuration and property conversion |

## junit

| Class | Scope | State | Reason |
|---|---|---|---|
| `junit/blocks/RpcDispatcherAnycastMultipleCallsTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/blocks/RpcDispatcherAnycastServerObject` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/blocks/RpcDispatcherAnycastTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/blocks/RpcDispatcherExceptionTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/blocks/RpcDispatcherInterruptTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/blocks/RpcDispatcherSerializationTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/blocks/RpcDispatcherUnicastMethodExceptionTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/blocks/RpcDispatcherUnitTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/protocols/FORK_UnitTest` | out | - | FORK: in no cache-stack value |
| `junit/tests/ChannelTest` | in | ported | channel life cycle (JChannel), every stack |
| `junit/tests/ChannelTestBase` | out | - | shared base or helper of other classes, no test method of its own |
| `junit/tests/CloseTest` | in | adapted | channel life cycle (JChannel), every stack |
| `junit/tests/ConcurrentCloseTest` | in | adapted | channel life cycle (JChannel), every stack |
| `junit/tests/ConcurrentFlushTest` | out | - | FLUSH and state transfer: in no cache-stack value |
| `junit/tests/ConcurrentStartupTest` | in | partial 2/3 | GMS: join, leave, view change |
| `junit/tests/ConcurrentStartupTestWithState` | out | - | FLUSH and state transfer: in no cache-stack value |
| `junit/tests/ConnectTest` | in | adapted | channel life cycle (JChannel), every stack |
| `junit/tests/Deadlock2Test` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/tests/DiscardTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit/tests/DiscoveryTest2` | in | adapted | discovery responses and their cache |
| `junit/tests/DuplicateTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit/tests/FifoOrderTest` | in | adapted | channel life cycle (JChannel), every stack |
| `junit/tests/FlushTest` | out | - | FLUSH and state transfer: in no cache-stack value |
| `junit/tests/GossipRouterTest` | out | - | GossipRouter, TUNNEL, TCPGOSSIP: in no cache-stack value |
| `junit/tests/JoinTest` | in | adapted | channel life cycle (JChannel), every stack |
| `junit/tests/LargeStateTransferTest` | out | - | FLUSH and state transfer: in no cache-stack value |
| `junit/tests/LastMessageDroppedTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit/tests/LoopbackTest` | in | adapted | channel life cycle (JChannel), every stack |
| `junit/tests/MergeTest` | in | adapted | merge: MERGE3 and GMS |
| `junit/tests/MessageBundlingTest` | out | - | logical name and message bundling measurement |
| `junit/tests/MessageDispatcherUnitTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/tests/NAKACK_Test` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit/tests/OOBTest` | in | adapted | NAKACK2 delivery, retransmission and digests |
| `junit/tests/OverlappingMergeTest` | in | adapted | merge: MERGE3 and GMS |
| `junit/tests/OverlappingUnicastMergeTest` | in | adapted | UNICAST3 delivery, connections and retransmission |
| `junit/tests/ReconciliationTest` | out | - | FLUSH and state transfer: in no cache-stack value |
| `junit/tests/RejectionPoliciesTest` | out | - | JVM threads and thread pools |
| `junit/tests/ReplicatedHashMapTest` | out | - | blocks (RPC, locks, counters, caches): an application layer above the channel |
| `junit/tests/SequencerMergeTest` | out | - | SEQUENCER: in no cache-stack value |
| `junit/tests/SequencerOrderTest` | out | - | SEQUENCER: in no cache-stack value |
| `junit/tests/SslContextFactoryTest` | in | not yet | the transport's XML tls.* component (SslContextFactory): not ported with the socket factory, which takes certificates from the application; it belongs to the XML configuration work |
| `junit/tests/StateTransferTest` | out | - | FLUSH and state transfer: in no cache-stack value |
| `junit/tests/StateTransferTest2` | out | - | FLUSH and state transfer: in no cache-stack value |
| `junit/tests/TCPGOSSIP_Test` | out | - | GossipRouter, TUNNEL, TCPGOSSIP: in no cache-stack value |
| `junit/tests/TUNNELDeadLockTest` | out | - | GossipRouter, TUNNEL, TCPGOSSIP: in no cache-stack value |
| `junit/tests/TUNNEL_Test` | out | - | GossipRouter, TUNNEL, TCPGOSSIP: in no cache-stack value |
| `junit/tests/ThreadFactoryTest` | out | - | JVM threads and thread pools |
| `junit/tests/TransportThreadPoolTest` | out | - | JVM threads and thread pools |
| `junit/tests/UUIDCacheClearTest` | in | not yet | UNICAST3 delivery, connections and retransmission |

## byteman

| Class | Scope | State | Reason |
|---|---|---|---|
| `byteman/tests/byteman/ASYM_ENCRYPT_BlockTest` | out | - | ENCRYPT protocols: in no cache-stack value (a custom stack file can name them) |
| `byteman/tests/byteman/BecomeServerTest` | in | adapted | GMS: join, leave, view change |
| `byteman/tests/byteman/MessageBeforeConnectedTest` | in | adapted | GMS: join, leave, view change |
| `byteman/tests/byteman/RingBufferSeqnoTest` | out | - | RingBuffer and the ring bundlers: no cache stack configures them |
| `byteman/tests/byteman/SequencerFailoverTest` | out | - | SEQUENCER: in no cache-stack value |
| `byteman/tests/byteman/ServerTest` | in | adapted | TCP transport and its connections (BaseServer, TcpServer) |
| `byteman/tests/helpers/BecomeServerTestHelper` | out | - | shared base or helper of other classes, no test method of its own |
| `byteman/tests/helpers/MessageBeforeConnectedTestHelper` | out | - | shared base or helper of other classes, no test method of its own |
| `byteman/tests/helpers/RttTestHelper` | out | - | byteman helper, no test method |
| `byteman/tests/helpers/SendUnicast` | out | - | byteman helper, no test method |
| `byteman/tests/helpers/SequencerFailoverTestHelper` | out | - | byteman helper, no test method |
| `byteman/tests/helpers/ServerTestHelper` | out | - | shared base or helper of other classes, no test method of its own |

## other

| Class | Scope | State | Reason |
|---|---|---|---|
| `other/tests/BufferSizeTest` | out | - | manual program or its helper, no test method |
| `other/tests/CheckGaps` | out | - | manual program or its helper, no test method |
| `other/tests/CheckMonotonicallyIncreasingNumbers` | out | - | manual program or its helper, no test method |
| `other/tests/FlowControlTest` | out | - | manual program or its helper, no test method |
| `other/tests/GridFilesystemTest` | out | - | manual program or its helper, no test method |
| `other/tests/HexToBinary` | out | - | manual program or its helper, no test method |
| `other/tests/InfinispanStackMerge3Test` | in | not yet | merge on the Infinispan stack; a program with main(), no @Test method |
| `other/tests/LargeState` | out | - | manual program or its helper, no test method |
| `other/tests/MakeUnique` | out | - | manual program or its helper, no test method |
| `other/tests/McastDiscovery` | out | - | manual program or its helper, no test method |
| `other/tests/McastReceiverTest` | out | - | manual program or its helper, no test method |
| `other/tests/McastSenderTest` | out | - | manual program or its helper, no test method |
| `other/tests/MessageDispatcherSpeedTest` | out | - | manual program or its helper, no test method |
| `other/tests/MessageSendTest` | out | - | manual program or its helper, no test method |
| `other/tests/ModClusterAdvertizeListener` | out | - | manual program or its helper, no test method |
| `other/tests/MulticastTest` | out | - | manual program or its helper, no test method |
| `other/tests/MulticastTest2` | out | - | manual program or its helper, no test method |
| `other/tests/NioClientTest` | out | - | manual program or its helper, no test method |
| `other/tests/NioServerPerfTest` | out | - | manual program or its helper, no test method |
| `other/tests/ParseMessages` | out | - | manual program or its helper, no test method |
| `other/tests/ParseMessagesFields` | out | - | manual program or its helper, no test method |
| `other/tests/ParsePacketDissections` | out | - | manual program or its helper, no test method |
| `other/tests/PingPong` | out | - | manual program or its helper, no test method |
| `other/tests/PingPongDatagram` | out | - | manual program or its helper, no test method |
| `other/tests/Probe` | out | - | manual program or its helper, no test method |
| `other/tests/RoundTrip` | out | - | manual program or its helper, no test method |
| `other/tests/RoundTripRpc` | out | - | manual program or its helper, no test method |
| `other/tests/RouterStubGet` | out | - | manual program or its helper, no test method |
| `other/tests/RpcDispatcherBlocking` | out | - | manual program or its helper, no test method |
| `other/tests/RpcDispatcherSpeedTest` | out | - | manual program or its helper, no test method |
| `other/tests/ShmTest` | out | - | manual program or its helper, no test method |
| `other/tests/UnicastTest` | out | - | manual program or its helper, no test method |
| `other/tests/UnicastTestRpc` | out | - | manual program or its helper, no test method |
| `other/tests/UnicastTestTcp` | out | - | manual program or its helper, no test method |
| `other/tests/UnicastTestTcpRpc` | out | - | manual program or its helper, no test method |
| `other/tests/UnicastTestTcpSlow` | out | - | manual program or its helper, no test method |
| `other/tests/mcast` | out | - | manual program or its helper, no test method |
| `other/tests/rt/RtReceiver` | out | - | manual program or its helper, no test method |
| `other/tests/rt/RtTransport` | out | - | manual program or its helper, no test method |
| `other/tests/rt/transports/JGroupsTransport` | out | - | manual program or its helper, no test method |
| `other/tests/rt/transports/NioTransport` | out | - | manual program or its helper, no test method |
| `other/tests/rt/transports/ServerTransport` | out | - | manual program or its helper, no test method |
| `other/tests/rt/transports/TcpTransport` | out | - | manual program or its helper, no test method |
| `other/tests/rt/transports/UdpTransport` | out | - | manual program or its helper, no test method |

## perf

| Class | Scope | State | Reason |
|---|---|---|---|
| `perf/tests/perf/JPerf` | out | - | performance tool, no test method |
| `perf/tests/perf/MPerf` | out | - | performance tool, no test method |
| `perf/tests/perf/MPerfRpc` | out | - | performance tool, no test method |
| `perf/tests/perf/PerfUtil` | out | - | performance tool, no test method |
| `perf/tests/perf/ProgrammaticUPerf` | out | - | performance tool, no test method |
| `perf/tests/perf/ProgrammaticUPerf2` | out | - | performance tool, no test method |
| `perf/tests/perf/UPerf` | out | - | performance tool, no test method |
| `perf/tests/perf/UdpPerf` | out | - | performance tool, no test method |

## stress

| Class | Scope | State | Reason |
|---|---|---|---|
| `stress/tests/BundlerStressTest` | out | - | stress program, no test method |
| `stress/tests/RemoteGetStressTest` | out | - | stress program, no test method |
| `stress/tests/RingBufferLocklessStressTest` | out | - | stress program, no test method |
| `stress/tests/RingBufferStressTest` | out | - | stress program, no test method |
| `stress/tests/TableStressTest` | out | - | stress program, no test method |
| `stress/tests/TimeSchedulerStressTest` | out | - | stress program, no test method |

## util

| Class | Scope | State | Reason |
|---|---|---|---|
| `util/util/CountTests` | out | - | TestNG reporting and profiling helpers, no test method |
| `util/util/DumpData` | out | - | TestNG reporting and profiling helpers, no test method |
| `util/util/JUnitXMLReporter` | out | - | TestNG reporting and profiling helpers, no test method |
| `util/util/ProfilingHelper` | out | - | TestNG reporting and profiling helpers, no test method |
| `util/util/ProtPerfHelper` | out | - | TestNG reporting and profiling helpers, no test method |

## Methods out of scope in classes in scope

| Method | Reason |
|---|---|
| `FlowControlUnitTest#testNonBlockingFlowControlUnicast` | `UFC_NB` and `MFC_NB`, which are in no cache-stack value |
| `FlowControlUnitTest#testNonBlockingFlowControlMulticast` | `UFC_NB` and `MFC_NB`, which are in no cache-stack value |
| `FlowControlUnitTest#testNonBlockingFlowControlWithMessageQueueBlocking` | `UFC_NB` and `MFC_NB`, which are in no cache-stack value |
| `FlowControlUnitTest#testNonBlockingFlowControlWithMessageQueueBlockingMulticast` | `UFC_NB` and `MFC_NB`, which are in no cache-stack value |
| `ChannelTest#testNullMessage` | Java null |
| `ServerUnitTest#testSendNullData` | Java null |
| `ServerUnitTest#testAsyncConnectThenSend` | NioServer only |
| `DigestTest#testConstructor2` | Java copy and immutability semantics; Rust values cannot express them |
| `DigestTest#testCopyConstructor` | Java copy and immutability semantics; Rust values cannot express them |
| `DigestTest#testCopyConstructor2` | Java copy and immutability semantics; Rust values cannot express them |
| `DigestTest#testCopyConstructor3` | Java copy and immutability semantics; Rust values cannot express them |
| `DigestTest#testImmutability2` | Java copy and immutability semantics; Rust values cannot express them |
| `DigestTest#testImmutability3` | Java copy and immutability semantics; Rust values cannot express them |
| `DigestTest#testCopy` | Java copy and immutability semantics; Rust values cannot express them |
| `DigestTest#testCopy2` | Java copy and immutability semantics; Rust values cannot express them |
| `UnicastUnitTest#testUnicastMessageInCallbackExistingMember` | the assertions are commented out upstream |
| `MessageTest#testSetObject` | Java object serialization |
| `MessageTest#testSetObjectWithByteBuffer` | Java object serialization |
| `MessageTest#testSetNullObject` | Java object serialization |
| `MessageTest#testSerializableFlag` | Java object serialization |
| `MessageTest#testSetObjectWithVariousTypes` | Java object serialization |
| `BitsTest#testWriteAndReadLongByteBuffer` | java.nio.ByteBuffer overloads |
| `BitsTest#testWriteAndReadIntByteBuffer` | java.nio.ByteBuffer overloads |
| `BitsTest#testWriteAndReadLongSequenceByteBuffer` | java.nio.ByteBuffer overloads |
| `BitsTest#testAsciiStringByteBuffer` | java.nio.ByteBuffer overloads |
| `BitsTest#testStringByteBuffer` | java.nio.ByteBuffer overloads |
| `BitsTest#testFloatByteBuffer` | java.nio.ByteBuffer overloads |
| `BitsTest#testDoubleByteBuffer` | java.nio.ByteBuffer overloads |
| `FragTest#testNioHeapMessage` | java.nio and composite message types |
| `FragTest#testNioDirectMessage` | java.nio and composite message types |
| `FragTest#testCompositeMessage` | java.nio and composite message types |
| `FragTest#testObjectMessageWithEncryption` | ASYM_ENCRYPT or COMPRESS |
| `FragTest#testObjectMessageWithCompression` | ASYM_ENCRYPT or COMPRESS |
| `FragTest#testObjectMessage3` | an application's own object type: an `ObjectMessage` here carries the crate's types |
| `FragTest#testObjectMessage4` | an application's own object type: an `ObjectMessage` here carries the crate's types |
| `FragmentedMessageTest#testFragmentationWithBytesMessage` | FRAG4 cuts a `BytesMessage`'s array and never serializes the message |
| `FragmentedMessageTest#testFragmentationWithObjectMessage2` | an application's own object type: an `ObjectMessage` here carries the crate's types |
| `FragmentedMessageTest#testFragmentationWithObjectMessage3` | an application's own object type: an `ObjectMessage` here carries the crate's types |
| `ObjectMessageTest#testObject` | an application's own object type: an `ObjectMessage` here carries the crate's types |
| `ObjectMessageTest#testObject2` | an application's own object type: an `ObjectMessage` here carries the crate's types |
| `ObjectMessageTest#testObject3` | a Java type an `ObjectMessage` here does not carry |
| `ObjectMessageTest#testObject4` | a Java type an `ObjectMessage` here does not carry |
| `ObjectMessageTest#testObject5` | a Java type an `ObjectMessage` here does not carry |
| `ObjectMessageTest#testIncorrectSize` | an object that reports a wrong size: an `ObjectMessage` here carries the crate's types |
| `ObjectMessageTest#testIncorrectSizeWithFRAG4` | an object that reports a wrong size: an `ObjectMessage` here carries the crate's types |
| `FragmentedMessageTest#testFragmentationWithNioHeapMessage` | java.nio and composite message types |
| `FragmentedMessageTest#testFragmentationWithNioDirectMessage` | java.nio and composite message types |
| `FragmentedMessageTest#testFragmentationWithCompositeMessage` | java.nio and composite message types |
| `SizeTest#testFdSockHeaders` | header of a protocol in no cache-stack value |
| `SizeTest#testGossipData` | header of a protocol in no cache-stack value |
| `SizeTest#testRelayHeader` | header of a protocol in no cache-stack value |
| `SizeTest#testSiteUUID` | header of a protocol in no cache-stack value |
| `SizeTest#testEncryptHeader` | header of a protocol in no cache-stack value |
| `SizeTest#testCompressHeader` | header of a protocol in no cache-stack value |
| `SizeTest#testDhHeader` | header of a protocol in no cache-stack value |
| `VersionTest#testIfManifestContainsImplementationVersion` | the jar manifest |
| `ConfiguratorTest#testProgrammaticCreationAndVariableSubstitution` | Java reflection over `@Property` fields of a test class; what it checks, properties filling attributes, is compared with JGroups by `stack_infinispan_test` |
| `UtilTest#testShuffle` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testPermutations` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testOrderedPermutation` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testOrder` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testGetNextHigher` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testTossWeightedCoin` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testPrintBytes` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testPrintBytes2` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testProductBiggerThan` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testIsAsciiString` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testReadBytes2` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testSerialization` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testPrimitiveToStream` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testExceptionToStream` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testExceptionWithStackTrace` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testCombine` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testBufferToArray` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testRandom` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testPickRandomElement` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testPickRandomElement2` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testPickRandomElementFromSet` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testReadStringArray` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testReadLine` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testWaitUntilAllChannelsHaveSameView` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testEnumeration` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testToUUID` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testBridgeMembers` | RELAY |
| `UtilTest#testGetSites` | RELAY |
| `GMS_MergeTest#testMergeRequestTimeoutWithFlush` | FLUSH |
| `GMS_MergeTest#testMergeAsymmetricPartitionsWithFlush` | FLUSH |
| `GMS_MergeTest#testMergeAsymmetricPartitionsWithFlush2` | FLUSH |
| `GMS_MergeTest#testConcurrentMergeTwoPartitionsWithFlush` | FLUSH |
| `GMS_MergeTest#testConcurrentMergeMultiplePartitionsWithFlush` | FLUSH |
| `GMS_MergeTest#testSimpleMergeWithFlush` | FLUSH |
| `SizeTest#testAuthHeader` | header of a protocol in no cache-stack value |
| `SizeTest#testSequencerHeader` | header of a protocol in no cache-stack value |
| `SizeTest#testStateHeader` | header of a protocol in no cache-stack value |
| `SizeTest#testStompHeader` | header of a protocol in no cache-stack value |
| `UtilTest#testAllEqual` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testChanged` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testFlags` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testGetProperty` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testGetProperty2` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testWriteByteBuffer` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testObjectToByteArrayWithLargeString` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testObjectToByteArrayWithLargeString2` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testObjectToByteArrayWithLargeString3` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testObjectToByteArrayWithLargeString4` | Java-only helper with no counterpart on the wire or in configuration |
| `UtilTest#testObjectToByteArrayWithLargeString5` | Java-only helper with no counterpart on the wire or in configuration |
| `MessageBatchTest#testCreation` | builds a `BatchMessage`, a message type no ported protocol creates, and nothing of `MessageBatch` |
| `MessageBatchTest#testAddBatchToItself` | `add_batch` borrows the batch mutably and the one it adds, so a batch cannot be added to itself |
| `UtilTest#testStringMarshalling` | Java object marshalling: an `ObjectMessage` here carries the crate's types |
| `UtilTest#testStringMarshalling2` | Java object marshalling: an `ObjectMessage` here carries the crate's types |
| `UtilTest#testAttributeNameToMethodName` | Java setter naming, for reflection |
| `UtilTest#testMethodNameToAttributeName` | Java setter naming, for reflection |
| `UtilTest#testPickNextN` | `Util.pickNext` of several is called by CENTRAL_LOCK and COUNTER alone, in no cache-stack value |
| `UtilTest#testParseSemicolonDelimitedString` | no class of `upstream/src` splits at `;` with `Util.parseStringList` or `parseStringArray` |
| `UtilTest#testParseSemicolonDelimitedString2` | no class of `upstream/src` splits at `;` with `Util.parseStringList` or `parseStringArray` |
| `UtilTest#testParseHost` | `Util.parseHost` is called by no class of `upstream/src` |
| `PropertyConvertersTest#testNetworkList` | interface lists are for multicast and diagnostics (`TP.receive_interfaces`, MPING, `DiagnosticsHandler`), which are not ported |
| `ProtocolConfigurationTest#testDependencyOrdering` | `@Property(dependsUpon)`: the order Java setters are called in by reflection |
| `ProtocolConfigurationTest#testResolutionOfDependencies` | `@Property(dependsUpon)`: the order Java setters are called in by reflection |
| `ProtocolConfigurationTest#testConfigurableObject` | `@Component` on an object a Java class name makes by reflection |
| `InetAddressChecksTest#testWhichIPStacksAvailable` | asserts nothing; it prints `Util.isStackAvailable` |
| `NAKACK2_NoRetransmissionTest#testThreadPoolDiscardingMessages` | fills the Java transport's thread pool until it rejects; the port has no pool that rejects a message |
| `ExtendedUUIDTest#testSiteMaster` | `SiteMaster`, a RELAY address type; RELAY is in no cache-stack value |
| `ExtendedUUIDTest#testSiteUUID` | `SiteUUID`, a RELAY address type; RELAY is in no cache-stack value |
| `ViewTest#testConstructor` | Java null: `new View(creator, id, null)` must throw, and a member list here cannot be null |
| `SizeTest#testByteArray` | `ByteArray`, Java's offset-and-length view of a `byte[]` (its own `ByteArrayTest` is out); a slice here, never on the wire by itself |
| `SizeTest#testFragHeader3` | `Frag3Header` is `FRAG3`'s, which is in no cache-stack value |
| `HeadersTest#testGetHeaderWithMultipleIDs` | `Headers.getHeader(Header[], short...)` is called by no class of `upstream/src` |
| `HeadersTest#testResize` | the growth of the Java `Header[]` by `Headers.resize`; the headers here are a `Vec` |
| `PromiseTest#testGetResultWithTimeoutAndInterrupt` | interrupts the waiting Java thread; a tokio task cannot be interrupted, only dropped |
| `TimeSchedulerTest#testExecute` | `TimeScheduler.execute` hands a task to the Java thread pool; the port calls `tokio::spawn` |
| `TimeSchedulerTest#testImmediateExecution` | `TimeScheduler.execute` hands a task to the Java thread pool; the port calls `tokio::spawn` |
| `TimeSchedulerTest#testCancel` | stopping the scheduler object and counting its queue; the port has none, every task has its own handle |
| `TimeSchedulerTest#testShutdown` | stopping the scheduler object and counting its queue; the port has none, every task has its own handle |
| `TimeSchedulerTest#testShutdown2` | stopping the scheduler object and counting its queue; the port has none, every task has its own handle |
| `TimeSchedulerTest#testSchedulingTasksThenCancellingEverySecondTask` | one-shot `schedule` into the scheduler's queue; the port sleeps in the task that waits (`tokio::time::sleep`) |
| `TimeSchedulerTest#test2Tasks` | one-shot `schedule` into the scheduler's queue; the port sleeps in the task that waits (`tokio::time::sleep`) |
| `TimeSchedulerTest#testTasksPreemptingEachOther` | one-shot `schedule` into the scheduler's queue; the port sleeps in the task that waits (`tokio::time::sleep`) |
| `TimeSchedulerTest#testRepeatingTask` | `scheduleAtFixedRate`: of the protocols only `FD_HOST` calls it, in no cache-stack value |
