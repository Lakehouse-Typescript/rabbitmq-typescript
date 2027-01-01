# Authentication providers

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

The built-in `users` option authenticates users against a static username and secret
map. An `authenticationProvider` can supply authentication from an external identity
system and associate each session with virtual-host resource permissions, topic
permissions, tags, provider state, or an expiry time. Server-level permissions remain in
effect alongside permissions returned by the provider. Password authentication accepts
the PLAIN and AMQPLAIN mechanisms. The ANONYMOUS mechanism is offered by default and
uses the `guest` username and secret. Guest login works over loopback connections only
unless `allowGuestRemote` is enabled. Set `anonymousLogin` to a `{ username, secret }`
pair to select another identity, or set it to `false` to offer password mechanisms only.

TLS listeners can offer the RabbitMQ-compatible `EXTERNAL` mechanism when
`externalAuthentication` is configured. Set `requestCert: true` and provide the client
certificate CA in the TLS options. The server verifies the certificate and maps its
`distinguishedName`, `commonName`, or a selected `subjectAltName` to the authenticated
username. An authentication provider receives that username with `mechanism: "EXTERNAL"`
and an empty secret. A `subjectAltName` mapping defaults to the first DNS name.

```ts
const server = createRabbitMqServer({
  tls: {
    port: 5671,
    options: {
      key: readFileSync("./server-key.pem"),
      cert: readFileSync("./server-cert.pem"),
      ca: readFileSync("./client-ca.pem"),
      requestCert: true,
      rejectUnauthorized: true,
    },
  },
  externalAuthentication: { usernameFrom: "commonName" },
});
```

The extracted username is looked up through the configured `users` map or
`authenticationProvider`, then receives the same virtual-host and resource authorization
as a password-authenticated user.

The example uses an application-provided `identityService` for verification and refresh.

```ts
const server = createRabbitMqServer({
  authenticationProvider: {
    authenticate: async ({ username, secret }) => {
      if (!await identityService.verify(username, secret)) {
        return undefined;
      }
      return {
        username,
        permissions: {
          "/": {
            configure: "^app\\.",
            write: "^app\\.",
            read: "^app\\.",
          },
        },
        expiresAt: Date.now() + 15 * 60 * 1000,
      };
    },
    updateSecret: async (user, newSecret, reason) => {
      const refreshed = await identityService.refresh(user.username, newSecret, reason);
      return refreshed === undefined
        ? undefined
        : { ...user, expiresAt: refreshed.expiresAt };
    },
  },
});
```

`expiresAt` is an absolute Unix timestamp in milliseconds. A session closes with AMQP
reply code 320 when its credential expires. A successful `connection.update-secret`
refresh replaces the session's provider state, permissions, tags, and expiry. Existing
consumers are checked again, and the broker cancels consumers that have lost read access
to their queues. A provider that returns a non-expiring user can accept secret updates by
implementing `updateSecret`. Built-in static users without expiry keep the protocol
method compatible as a no-op.
