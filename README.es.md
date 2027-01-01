# jgroups

<!-- languages:begin -->
[English](README.md) · [Русский](README.ru.md) · [中文](README.zh-CN.md) · **Español**
<!-- languages:end -->
<!-- translation of README.md: 9719bde12b9f -->

Un port no oficial a Rust de [JGroups](https://github.com/belaban/JGroups) 5.3.16.Final, el conjunto de herramientas
Java para la comunicación fiable en clúster: canales, pertenencia al grupo (GMS), detección de fallos, fiabilidad de
los mensajes y el transporte TCP. No está afiliado al proyecto JGroups ni cuenta con su respaldo; el código de JGroups
se distribuye bajo la Apache License 2.0 y está fijado en `upstream/` como referencia.

Está hecho para interoperar con JGroups a nivel de protocolo: un nodo Rust y un nodo Java de la misma versión se unen
a un mismo clúster. [mock-server](https://github.com/oxidestack/mock-server) lo usa para su modo en clúster.

Estado: esta es la rama `v5.3`, donde el port de 5.3.16.Final está en curso y todavía no se ha publicado nada. El
código de aquí habla el formato de transmisión de 5.3.16.Final, así que se une a clústeres de nodos 5.3 y no de nodos
5.2; el comportamiento que 5.3 cambió sin cambiar los bytes sigue siendo el de 5.2.28.Final. El port publicado de
5.2.28.Final es `0.1.x`, en las ramas `v5.2` y `main`.

## Qué cubre

No se ha portado todo JGroups: el alcance son los protocolos y la configuración de las pilas para las que se escribió,
y dentro de ese alcance cualquier diferencia con el comportamiento de JGroups es un error.

- **Transportes**: `TCP` y `SHARED_LOOPBACK`, un transporte dentro del proceso para pruebas.
- **Descubrimiento (discovery)**: `TCPPING`, `DNS_PING` (registros A y SRV, `dns_address`), `FILE_PING` y `JDBC_PING2` sobre una tabla a la que la aplicación le da acceso.
- **Pertenencia y detección de fallos**: `GMS`, `MERGE3`, `FD_SOCK2`, `FD_ALL3`, `VERIFY_SUSPECT2`.
- **Entrega fiable, control de flujo, fragmentación**: `NAKACK2`, `UNICAST3`, `STABLE`, `UFC`, `MFC`, `FRAG2`, `FRAG4`, `RED`.
- **Configuración**: el XML de pila de JGroups, con la sustitución `${VAR:default}` tal como la hace JGroups.
- **TLS**: con la feature de cargo `tls`, TLS 1.3 con autenticación del cliente en los sockets de `TCP`, sobre rustls.
  La aplicación aporta los certificados (`transport::tcp::tls`) y puede reemplazarlos con el canal en marcha; el
  certificado del par al que se conecta debe nombrar la dirección marcada o un nombre configurado. `TlsConfig::pinned`
  confía en cambio solo en los certificados dados, incluidos los de versión 1 como el de Keycloak, y no comprueba
  ningún nombre; a diferencia de Java, rechaza uno fuera de su validez y cualquier otro certificado firmado con su
  clave. A diferencia de Java, no reanuda ninguna sesión TLS, así que el certificado se comprueba en cada conexión. Los
  atributos XML `tls.*` no están portados. Una conexión entrante rechazada se registra a través del crate `log`.
- **TLS no cubre el puerto de `FD_SOCK2`**: con mTLS activado, el puerto de detección de fallos sigue sin cifrar y sin
  autenticar, como en JGroups 5.3.16. Quien llegue a él averigua el nombre del clúster y el identificador del miembro, y
  con conexiones falsificadas puede hacer que este sospeche de un miembro vivo; antes de expulsarlo, `VERIFY_SUSPECT2`
  se lo pregunta por el transporte. Permita el acceso al puerto solo a los miembros del clúster (por defecto, el puerto
  del transporte más 100).

Una configuración que nombra un protocolo fuera de esta lista se rechaza con un mensaje que lo nombra. Una aplicación
puede añadir protocolos, protocolos de descubrimiento y cabeceras propios: implemente `stack::Protocol` y regístrelo con
`stack::add_protocol`.

## Líneas de versiones

| Versión del crate | JGroups | Rama |
|---|---|---|
| `0.1.x` | 5.2.28.Final | `v5.2`; también `main` hasta que se publique `0.2.0` |
| `0.2.x` | 5.3.16.Final | `v5.3` |

Un nodo de JGroups 5.3 rechaza las tramas de un nodo 5.2, así que los dos ports son dos líneas de versiones: antes de
1.0, Cargo considera incompatibles `0.1` y `0.2`, y un requisito `jgroups = "0.1"` nunca toma el port de 5.3. `main`
se queda en la línea 5.2, donde se etiquetan las versiones `0.1.x`, hasta que el port de 5.3 esté listo para
publicarse; entonces `v5.3` se fusiona en `main` y `0.1.x` continúa en `v5.2`. Un proyecto que depende por ruta de una
copia de trabajo debe mantenerla en la línea que exige: una copia en `v5.3` no satisface `version = "0.1"`, así que use
para ella otro clon o worktree.

## Instalación

La línea `0.1.x` está en crates.io:

```toml
[dependencies]
jgroups = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

`0.2.0` no está publicada: para probar esta rama, dependa del repositorio,
`jgroups = { git = "https://github.com/oxidestack/jgroups", branch = "v5.3" }`. El crate
necesita Rust 1.88 o posterior y funciona sobre [Tokio](https://tokio.rs).

## Ejemplo

Dos canales sobre el transporte dentro del proceso se unen a un mismo clúster y uno envía un mensaje al otro:

```rust
use jgroups::channel::JChannel;

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), jgroups::channel::ChannelError> {
    let config = r#"<config>
        <SHARED_LOOPBACK/><SHARED_LOOPBACK_PING/>
        <NAKACK2/><UNICAST3/><STABLE/><GMS print_local_addr="false"/>
    </config>"#;

    let a = JChannel::new(config).await?;
    let b = JChannel::new(config).await?;
    a.connect("demo").await?;
    b.connect("demo").await?;

    b.send(Some(a.local_address()), b"hello".to_vec()).await?;
    let (from, payload) = a.receive().await.expect("a message");
    println!("{from:?} sent {}", String::from_utf8_lossy(&payload));

    b.close().await;
    a.close().await;
    Ok(())
}
```

En red, la pila nombra en su lugar `TCP` y un protocolo de descubrimiento, como cualquier configuración de JGroups:
`<TCP bind_port="7800"/><TCPPING initial_hosts="10.0.0.1[7800],10.0.0.2[7800]"/>`.

## Documentación

- Las guías, en inglés, ruso, chino y español: <https://oxidestack.github.io/jgroups/>, con la
  [actualización](docs/i18n/es/guide/upgrading.md) entre versiones.
- La documentación de la API: en docs.rs cuando el crate se publique; hasta entonces, `cargo doc --open`.
- Qué cambió en cada versión: [CHANGELOG.md](CHANGELOG.md).

## Compilar y probar

```sh
git submodule update --init upstream   # the pinned JGroups sources some tests read
cargo test
```

`make lint` ejecuta clippy, `make deny` comprueba licencias y avisos de seguridad, `make public-check` es la
comprobación previa a la publicación y `make site` construye el sitio de documentación.
[CONTRIBUTING.md](CONTRIBUTING.md) explica cómo contribuir; los commits llevan sign-off (DCO).

## Ayuda

Una pregunta sobre cómo funciona el crate puede ir primero a [DeepWiki](https://deepwiki.com/oxidestack/jgroups):
responde a partir del código y la documentación de este repositorio, y donde no coincide con la documentación, la
documentación tiene razón. Las preguntas que no resuelva van a
[Discussions](https://github.com/oxidestack/jgroups/discussions), y los errores a
[issues](https://github.com/oxidestack/jgroups/issues).

## Licencia

Código: Apache-2.0 ([LICENSE](LICENSE)). Documentación: CC-BY-4.0 ([LICENSE-docs](LICENSE-docs)). Lo que porta el
crate figura en [NOTICE](NOTICE).
