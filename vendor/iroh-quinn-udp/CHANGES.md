# Windows socket compatibility

Source: `iroh-quinn-udp` 0.5.7 from crates.io, SHA-256 `c53afaa1049f7c83ea1331f5ebb9e6ebc5fdd69c468b7a22dd598b02c9bcc973`. Licensed under MIT or Apache-2.0. Only the library sources, build script, package metadata and licenses are included.

On Windows, query `IPV6_V6ONLY` only on IPv6 sockets. If the network stack reports `WSAENOPROTOOPT`, `WSAEOPNOTSUPP` or an unsupported operation while configuring advanced socket options, use the crate's existing portable datagram implementation. Map successful `send_to` byte counts to `()` as required by the fallback interface. The rest of Iroh's connection and peer protocol stays the same.
