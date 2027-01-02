# Actualización

<!-- languages:begin -->
[English](../../../guide/upgrading.md) · [Русский](../../ru/guide/upgrading.md) · [中文](../../zh/guide/upgrading.md) · **Español**
<!-- languages:end -->
<!-- translation of docs/guide/upgrading.md: f693cc22c2a5 -->

Cómo pasar un proyecto de la versión de jgroups de la que depende a una más reciente. Busque la sección de cada
versión posterior a la suya y aplíquelas de la más antigua a la más reciente: pasar de 0.1.0 a una versión posterior
significa aplicar la sección de cada versión intermedia y luego la de la versión que quiere. Una versión que no
requiere cambios lo dice. Después, [actualice](#cómo-actualizar) a la versión más reciente en un solo paso: nunca hace
falta instalar antes una versión intermedia.

Cada sección enumera lo que la versión pide a su código o a su clúster: en **Action required**, un cambio que hay que
hacer antes de la actualización o junto con ella; en **Deprecated**, algo que todavía funciona y dejará de hacerlo en
una versión posterior; en **Removed**, algo que ya ha dejado de funcionar. El
[registro de cambios](https://github.com/oxidestack/jgroups/blob/main/CHANGELOG.md) recoge todo lo demás que cambió
cada versión. Solo las versiones tienen sección: una versión candidata (`-rc.N`) se describe en su release de GitHub, y
lo que cambia se escribe aquí bajo la versión que lo incluye.

La documentación de la versión que usa también está en este sitio: el selector de versión de la parte superior de
cada página cambia de una versión a otra, y una página de una versión antigua enlaza la misma página en la más reciente.

## Cómo actualizar

Las versiones siguen el [versionado semántico](https://semver.org/lang/es/spec/v2.0.0.html). Antes de 1.0, una nueva
versión menor (de 0.1 a 0.2) puede cambiar la API; una nueva versión de parche (de 0.1.0 a 0.1.1), no.

1. Lea las secciones siguientes de cada versión posterior a la suya y aplique sus cambios a su código y a sus
   configuraciones de pila.
2. Cambie la versión en su `Cargo.toml` (`jgroups = "0.2"`) o, para una versión de parche, ejecute
   `cargo update -p jgroups`.
3. Ejecute `cargo build` y sus pruebas. Un cambio de **Action required** que el compilador puede detectar aparece
   aquí; los demás son de comportamiento, y la sección dice cómo comprobarlos.
4. Un clúster se actualiza nodo a nodo. Cada versión habla el formato de transmisión (wire format) de la versión de
   JGroups que porta, de modo que sus nodos, los de la versión anterior y los nodos Java de esa versión de JGroups
   forman un mismo clúster. Una versión que porta otra versión de JGroups lo dice en **Action required**, con lo que
   eso significa para un clúster mixto.

## Actualizar a 0.2.0

Todavía no publicada; esta sección crece con el port. `0.2.x` porta JGroups 5.3.16.Final, `0.1.x` JGroups 5.2.28.Final.

### Action required

El formato de transmisión de JGroups 5.3 no es compatible con el de 5.2; `0.2.0` lo habla, así que un clúster no podrá
actualizarse nodo a nodo. Detenga todos los nodos, incluidos los Java, y arránquelos todos con JGroups 5.3 o `0.2.x`.

La configuración de la pila se lee como la lee JGroups, así que algunas que antes arrancaban ahora se rechazan o se
leen de otra forma:

- Un atributo que JGroups no tiene, un valor que no puede convertir y cualquier ajuste `tls.*` de `TCP` salvo
  `tls.enabled="false"` son ahora errores.
- `${name}` sin valor ni valor por defecto elimina el atributo en lugar de quedar como texto, y
  `conf::vars::substitute_variable` devuelve un `Option`.
- `send_buf_size`, `recv_buf_size` y `linger` de `TCP` se aplican, y `SocketOptions` los lleva a la fábrica de sockets.
- `jgroups.bind_addr`, `jgroups.bind_port`, `jgroups.external_addr` y `jgroups.external_port` del entorno ahora
  sustituyen los atributos del transporte, como en JGroups.
- `DNS_PING` consulta al servidor que nombra `dns_address`; antes el atributo se aceptaba y se ignoraba.
  `dns_record_type="SRV"` y `probe_transport_ports`, que antes se rechazaban o ignoraban, funcionan como en JGroups.
- `FdSock2Config` tiene dos campos nuevos, `external_addr` y `external_port`; constrúyalo con `..Default::default()`.
- `TCP` sin `bind_addr` escucha en una dirección del host que no es de loopback, como JGroups; antes escuchaba en
  `127.0.0.1`. El puerto del transporte y el de `FD_SOCK2` son ahora accesibles desde la red: revise su cortafuegos o
  ponga `bind_addr="127.0.0.1"` para que el nodo siga siendo local. Si el host tiene varias direcciones así, indique
  una. Un `TcpConfig` leído de una configuración tiene el mismo valor por defecto.
- `FD_SOCK2` sin un `bind_addr` propio escucha en todas las direcciones del host, como JGroups, sea cual sea la de
  `TCP`. Para no exponerlo a la red, dé un `bind_addr` a `FD_SOCK2` o defina `jgroups.bind_addr`, que ambos leen.
- `java.net.preferIPv4Stack=true` y `java.net.preferIPv6Addresses=true`, dados como propiedades de la pila o en el
  entorno, deciden ahora la familia de direcciones como en JGroups: un `bind_addr` de `TCP` o `FD_SOCK2` de la otra
  familia se ignora. Sin ellos, un nombre de host con direcciones de ambos tipos da su dirección IPv4.

El código que usa el módulo `wire` o los tipos de descubrimiento cambia con él:

- `TpHeader` tiene dos campos nuevos, `flag` e `index`; constrúyalo con `TpHeader::new`.
- `write_message_list` y `Message::write_to_no_addrs` ya no reciben una cabecera que omitir: cada mensaje de un lote
  lleva todas sus cabeceras.
- Un mensaje de descubrimiento lleva una lista: `PingData::write_streamable` y `read_streamable` dejan paso a
  `discovery::marshal` y `discovery::unmarshal`, y las variantes de `DiscoveryEvent` contienen un `Vec<PingData>`.
- `HeaderValue` tiene dos variantes nuevas: `Application`, para las cabeceras que registra una aplicación, y `FdSock2`.
- `HeaderValue::Gms`, `Merge`, `Stable` y `Verify` contienen un `Box` con su cabecera, y `NakAckHeader2::sender` es un
  `Option<Box<Address>>`: envuelva lo que construya en `Box::new`. La lectura de sus campos no cambia.
- `Address` tiene una variante nueva, `IpAddressNoHost`, una `IpAddress` con puerto y sin host: un `match` exhaustivo
  sobre `Address` necesita una rama para ella.
- `JChannel::local_address` y `physical_address`, y `ProtocolContext::local_address`, devuelven un `Address` en lugar
  de un `&Address`: una reconexión le da al canal una dirección nueva. Escriba `&channel.local_address()` donde se
  necesite una referencia, y quite los `.clone()`.

Un canal que vuelve a conectarse conserva lo configurado, como en JGroups:

- Un protocolo propio permanece en la pila tras `disconnect` y `connect`, y se arranca de nuevo la misma instancia;
  antes, uno configurado en la pila se creaba de nuevo y uno insertado en ejecución desaparecía. Uno que guarde estado
  de una sola conexión lo borra en `stop`. Lo mismo vale para un protocolo suyo que extiende uno portado, y
  para `FILE_PING` y `JDBC_PING2`: lo que se les ajustó se conserva.
- Los ajustes de `discard()` se conservan.
- `send` se acepta mientras el canal se conecta.

Cierre un canal con `close`. Uno que se descarta (drop) sin cerrarlo se detiene: sus tareas terminan, sus sockets se
cierran y los demás miembros lo ven como a un miembro que se ha caído. `drop` no puede esperar, así que todo esto
ocurre después de que retorne.

`send_message` devuelve un error en un canal que no está conectado ni conectándose, como `send`; antes devolvía `Ok`.
Ambos dicen «channel is disconnected» o «channel is closed» en lugar de «channel is not connected».

Cambios de comportamiento con JGroups 5.3 ([la lista](https://github.com/oxidestack/jgroups/blob/v5.3/docs/behaviour-5.3.md)):

- `MessageBatch::mode` es un `Option<Mode>` que se fija una sola vez, y `Mode::Mixed` desaparece.
- `TcpPingConfig` y `DnsPingConfig` tienen campos nuevos; constrúyalos con `..Default::default()`.
  `parse_comma_delimited_hosts` recibe el puerto por defecto como segundo argumento.
- Atributos que se aceptaban y se ignoraban ahora surten efecto: `max_length` y `log_accept_error` de `TCP`, `linger`
  de `FD_SOCK2`, `stagger_timeout`, `discovery_rsp_expiry_time` y `max_members_in_discovery_request` de los protocolos
  de descubrimiento, y `xmit_from_random_member` y `discard_delivered_msgs` de `NAKACK2`. Revise los valores de sus
  configuraciones. `FilePingConfig`, `FdSock2Config` y `Nakack2Config` tienen campos nuevos; constrúyalos con
  `..Default::default()`.
- `TCP` envía a través de una cola por cada par. `send` retorna en cuanto el mensaje está en la cola, espera mientras la
  cola de un par está llena y no falla porque falle una escritura: el mensaje se retransmite. `bundler_type`,
  `bundler.capacity`, `bundler.max_size`, `bundler.drop_when_full`, `non_blocking_sends` y `max_send_queue`, antes
  ignorados, ahora surten efecto; los valores por defecto de JGroups no cambian nada, salvo que
  `bundler.drop_when_full="true"` descarta en lugar de esperar.
- Los atributos de tiempo con sufijo de unidad (`2s`, `1m`) ahora surten efecto; antes se ignoraban y quedaba el valor
  por defecto. Igual `max_bytes` de `STABLE` con `k`, `m` o `g`. Revise los valores de sus configuraciones.
- `NAKACK2.max_xmit_req_size` vale 1024 por defecto.
- `TCP.tcp_nodelay` es false por defecto, como en JGroups 5.3; también en `TcpConfig::default`. Para mantener el
  comportamiento de 5.2, ponga `tcp_nodelay="true"`.
- `set_name` en un canal conectado no hace nada.
- Una conexión que no envía su dirección en `peer_addr_read_timeout` (1 s) se cierra.
- `MFC` descarta un multicast marcado `DONT_BLOCK` cuando no tiene créditos para él; antes esperaba.

La pila de protocolos está abierta a los protocolos de una aplicación, y sus tipos han cambiado para ello:

- `stack::Protocol` sustituye a `AsyncProtocol` y al trait síncrono, que no se usaba. No tiene `name`: el nombre se da a
  `ProtocolClass`, que pone el protocolo en una pila.
- `channel.insert_protocol_below("GMS", Box::new(p))` pasa a ser
  `channel.stack().insert(ProtocolClass::instance("NAME", Arc::new(p)), Position::Below, "GMS")`.
- `build_stack`, `BuiltStack`, `AsyncProtocolStack` y `DiscoveryProtocol` ya no son públicos; construya un canal a partir
  de un `ProtocolStack` con `JChannel::builder`.
- `TcpPing` y `DnsPing` aceptan cualquier `Transport`; `DnsPing::new` y `with_resolver` reciben además el puerto de
  enlace y el rango de puertos.
- Un protocolo que JGroups no conoce falla con el mensaje del propio JGroups,
  `JGRP000002: unable to load protocol ...`.

### Deprecated

Nada.

### Removed

La interoperación con nodos JGroups 5.2; para ellos, siga en `0.1.x`.

## Actualizar a 0.1.0

La primera versión de jgroups: un port del canal, la pertenencia al grupo, la detección de fallos, la entrega fiable y
el transporte TCP de JGroups 5.2.28.Final, interoperable a nivel de protocolo con los nodos Java de esa versión. No hay
nada desde lo que actualizar.

### Action required

Nada.

### Deprecated

Nada.

### Removed

Nada.
