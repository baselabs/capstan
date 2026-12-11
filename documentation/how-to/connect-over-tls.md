# Connect over TLS

This guide sets up the connection's TLS options. capstan turns TLS on by default and refuses to start
until you choose how the server's certificate is checked, so every pipeline that keeps the default
needs one of the settings below.

## Verify the server's certificate

Pass the CA that signed the server certificate:

```elixir
connection: [
  host: "replica.internal",
  port: 3306,
  username: "capstan",
  password: password,
  ssl_opts: [cacertfile: "/etc/myapp/mysql-ca.pem"]
]
```

capstan sets `verify: :verify_peer` and checks the certificate chain and the host name. Without an
explicit `server_name_indication`, the host name checked is the connection's `host`. `cacerts:` with
DER certificates works in place of `cacertfile:`. Other OTP `:ssl` client options in `ssl_opts` are
passed through; if you set `verify:` yourself, capstan adds no host name default.

## A self-signed MySQL certificate

MySQL generates a self-signed certificate at first start when none is configured. It has no subject
alternative name, so the host name check fails. Verify the chain and skip the host name:

```elixir
ssl_opts: [
  cacertfile: "/var/lib/mysql/ca.pem",
  server_name_indication: :disable
]
```

Copy the server's `ca.pem` from its data directory to the machine running capstan.

## Encrypt without verifying

To encrypt traffic without checking who answers, say so explicitly:

```elixir
ssl_opts: [verify: :verify_none]
```

This protects against passive listening only. Anyone able to redirect the connection can read it.

## Turn TLS off

```elixir
connection: [host: "127.0.0.1", port: 3306, username: "capstan", password: password, ssl: false]
```

Use this only on a trusted network, such as a local test server. With `caching_sha2_password` over a
plain connection, capstan never sends the password in clear text: it encrypts it with the server's
RSA public key. When that key is unavailable the connection attempt fails, and after
`max_command_retries` attempts the pipeline halts `:command_retries_exhausted`.

## What happens without a choice

With TLS on and `ssl_opts` naming neither a CA nor `verify`, `Capstan.start_link/1` returns
`{:error, :tls_verification_unspecified}` before opening a socket.
