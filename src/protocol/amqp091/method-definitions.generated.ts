export const AMQP_METHOD_DEFINITIONS = {
  "connection.start": {
    "classId": 10,
    "methodId": 10,
    "fields": [
      {
        "name": "version-major",
        "type": "octet",
        "reserved": false
      },
      {
        "name": "version-minor",
        "type": "octet",
        "reserved": false
      },
      {
        "name": "server-properties",
        "type": "table",
        "reserved": false
      },
      {
        "name": "mechanisms",
        "type": "longstr",
        "reserved": false
      },
      {
        "name": "locales",
        "type": "longstr",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.start-ok": {
    "classId": 10,
    "methodId": 11,
    "fields": [
      {
        "name": "client-properties",
        "type": "table",
        "reserved": false
      },
      {
        "name": "mechanism",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "response",
        "type": "longstr",
        "reserved": false
      },
      {
        "name": "locale",
        "type": "shortstr",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.secure": {
    "classId": 10,
    "methodId": 20,
    "fields": [
      {
        "name": "challenge",
        "type": "longstr",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.secure-ok": {
    "classId": 10,
    "methodId": 21,
    "fields": [
      {
        "name": "response",
        "type": "longstr",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.tune": {
    "classId": 10,
    "methodId": 30,
    "fields": [
      {
        "name": "channel-max",
        "type": "short",
        "reserved": false
      },
      {
        "name": "frame-max",
        "type": "long",
        "reserved": false
      },
      {
        "name": "heartbeat",
        "type": "short",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.tune-ok": {
    "classId": 10,
    "methodId": 31,
    "fields": [
      {
        "name": "channel-max",
        "type": "short",
        "reserved": false
      },
      {
        "name": "frame-max",
        "type": "long",
        "reserved": false
      },
      {
        "name": "heartbeat",
        "type": "short",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.open": {
    "classId": 10,
    "methodId": 40,
    "fields": [
      {
        "name": "virtual-host",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "reserved-1",
        "type": "shortstr",
        "reserved": true
      },
      {
        "name": "reserved-2",
        "type": "bit",
        "reserved": true
      }
    ],
    "hasContent": false
  },
  "connection.open-ok": {
    "classId": 10,
    "methodId": 41,
    "fields": [
      {
        "name": "reserved-1",
        "type": "shortstr",
        "reserved": true
      }
    ],
    "hasContent": false
  },
  "connection.close": {
    "classId": 10,
    "methodId": 50,
    "fields": [
      {
        "name": "reply-code",
        "type": "short",
        "reserved": false
      },
      {
        "name": "reply-text",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "class-id",
        "type": "short",
        "reserved": false
      },
      {
        "name": "method-id",
        "type": "short",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.close-ok": {
    "classId": 10,
    "methodId": 51,
    "fields": [],
    "hasContent": false
  },
  "connection.blocked": {
    "classId": 10,
    "methodId": 60,
    "fields": [
      {
        "name": "reason",
        "type": "shortstr",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.unblocked": {
    "classId": 10,
    "methodId": 61,
    "fields": [],
    "hasContent": false
  },
  "connection.update-secret": {
    "classId": 10,
    "methodId": 70,
    "fields": [
      {
        "name": "new-secret",
        "type": "longstr",
        "reserved": false
      },
      {
        "name": "reason",
        "type": "shortstr",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "connection.update-secret-ok": {
    "classId": 10,
    "methodId": 71,
    "fields": [],
    "hasContent": false
  },
  "channel.open": {
    "classId": 20,
    "methodId": 10,
    "fields": [
      {
        "name": "reserved-1",
        "type": "shortstr",
        "reserved": true
      }
    ],
    "hasContent": false
  },
  "channel.open-ok": {
    "classId": 20,
    "methodId": 11,
    "fields": [
      {
        "name": "reserved-1",
        "type": "longstr",
        "reserved": true
      }
    ],
    "hasContent": false
  },
  "channel.flow": {
    "classId": 20,
    "methodId": 20,
    "fields": [
      {
        "name": "active",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "channel.flow-ok": {
    "classId": 20,
    "methodId": 21,
    "fields": [
      {
        "name": "active",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "channel.close": {
    "classId": 20,
    "methodId": 40,
    "fields": [
      {
        "name": "reply-code",
        "type": "short",
        "reserved": false
      },
      {
        "name": "reply-text",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "class-id",
        "type": "short",
        "reserved": false
      },
      {
        "name": "method-id",
        "type": "short",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "channel.close-ok": {
    "classId": 20,
    "methodId": 41,
    "fields": [],
    "hasContent": false
  },
  "access.request": {
    "classId": 30,
    "methodId": 10,
    "fields": [
      {
        "name": "realm",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "exclusive",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "passive",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "active",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "write",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "read",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "access.request-ok": {
    "classId": 30,
    "methodId": 11,
    "fields": [
      {
        "name": "ticket",
        "type": "short",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "exchange.declare": {
    "classId": 40,
    "methodId": 10,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "exchange",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "type",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "passive",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "durable",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "auto-delete",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "internal",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "arguments",
        "type": "table",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "exchange.declare-ok": {
    "classId": 40,
    "methodId": 11,
    "fields": [],
    "hasContent": false
  },
  "exchange.delete": {
    "classId": 40,
    "methodId": 20,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "exchange",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "if-unused",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "exchange.delete-ok": {
    "classId": 40,
    "methodId": 21,
    "fields": [],
    "hasContent": false
  },
  "exchange.bind": {
    "classId": 40,
    "methodId": 30,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "destination",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "source",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "routing-key",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "arguments",
        "type": "table",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "exchange.bind-ok": {
    "classId": 40,
    "methodId": 31,
    "fields": [],
    "hasContent": false
  },
  "exchange.unbind": {
    "classId": 40,
    "methodId": 40,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "destination",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "source",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "routing-key",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "arguments",
        "type": "table",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "exchange.unbind-ok": {
    "classId": 40,
    "methodId": 51,
    "fields": [],
    "hasContent": false
  },
  "queue.declare": {
    "classId": 50,
    "methodId": 10,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "queue",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "passive",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "durable",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "exclusive",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "auto-delete",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "arguments",
        "type": "table",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "queue.declare-ok": {
    "classId": 50,
    "methodId": 11,
    "fields": [
      {
        "name": "queue",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "message-count",
        "type": "long",
        "reserved": false
      },
      {
        "name": "consumer-count",
        "type": "long",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "queue.bind": {
    "classId": 50,
    "methodId": 20,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "queue",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "exchange",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "routing-key",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "arguments",
        "type": "table",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "queue.bind-ok": {
    "classId": 50,
    "methodId": 21,
    "fields": [],
    "hasContent": false
  },
  "queue.unbind": {
    "classId": 50,
    "methodId": 50,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "queue",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "exchange",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "routing-key",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "arguments",
        "type": "table",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "queue.unbind-ok": {
    "classId": 50,
    "methodId": 51,
    "fields": [],
    "hasContent": false
  },
  "queue.purge": {
    "classId": 50,
    "methodId": 30,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "queue",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "queue.purge-ok": {
    "classId": 50,
    "methodId": 31,
    "fields": [
      {
        "name": "message-count",
        "type": "long",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "queue.delete": {
    "classId": 50,
    "methodId": 40,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "queue",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "if-unused",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "if-empty",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "queue.delete-ok": {
    "classId": 50,
    "methodId": 41,
    "fields": [
      {
        "name": "message-count",
        "type": "long",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.qos": {
    "classId": 60,
    "methodId": 10,
    "fields": [
      {
        "name": "prefetch-size",
        "type": "long",
        "reserved": false
      },
      {
        "name": "prefetch-count",
        "type": "short",
        "reserved": false
      },
      {
        "name": "global",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.qos-ok": {
    "classId": 60,
    "methodId": 11,
    "fields": [],
    "hasContent": false
  },
  "basic.consume": {
    "classId": 60,
    "methodId": 20,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "queue",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "consumer-tag",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "no-local",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "no-ack",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "exclusive",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "arguments",
        "type": "table",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.consume-ok": {
    "classId": 60,
    "methodId": 21,
    "fields": [
      {
        "name": "consumer-tag",
        "type": "shortstr",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.cancel": {
    "classId": 60,
    "methodId": 30,
    "fields": [
      {
        "name": "consumer-tag",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "no-wait",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.cancel-ok": {
    "classId": 60,
    "methodId": 31,
    "fields": [
      {
        "name": "consumer-tag",
        "type": "shortstr",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.publish": {
    "classId": 60,
    "methodId": 40,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "exchange",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "routing-key",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "mandatory",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "immediate",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": true
  },
  "basic.return": {
    "classId": 60,
    "methodId": 50,
    "fields": [
      {
        "name": "reply-code",
        "type": "short",
        "reserved": false
      },
      {
        "name": "reply-text",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "exchange",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "routing-key",
        "type": "shortstr",
        "reserved": false
      }
    ],
    "hasContent": true
  },
  "basic.deliver": {
    "classId": 60,
    "methodId": 60,
    "fields": [
      {
        "name": "consumer-tag",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "delivery-tag",
        "type": "longlong",
        "reserved": false
      },
      {
        "name": "redelivered",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "exchange",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "routing-key",
        "type": "shortstr",
        "reserved": false
      }
    ],
    "hasContent": true
  },
  "basic.get": {
    "classId": 60,
    "methodId": 70,
    "fields": [
      {
        "name": "reserved-1",
        "type": "short",
        "reserved": true
      },
      {
        "name": "queue",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "no-ack",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.get-ok": {
    "classId": 60,
    "methodId": 71,
    "fields": [
      {
        "name": "delivery-tag",
        "type": "longlong",
        "reserved": false
      },
      {
        "name": "redelivered",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "exchange",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "routing-key",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "message-count",
        "type": "long",
        "reserved": false
      }
    ],
    "hasContent": true
  },
  "basic.get-empty": {
    "classId": 60,
    "methodId": 72,
    "fields": [
      {
        "name": "reserved-1",
        "type": "shortstr",
        "reserved": true
      }
    ],
    "hasContent": false
  },
  "basic.ack": {
    "classId": 60,
    "methodId": 80,
    "fields": [
      {
        "name": "delivery-tag",
        "type": "longlong",
        "reserved": false
      },
      {
        "name": "multiple",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.reject": {
    "classId": 60,
    "methodId": 90,
    "fields": [
      {
        "name": "delivery-tag",
        "type": "longlong",
        "reserved": false
      },
      {
        "name": "requeue",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.recover-async": {
    "classId": 60,
    "methodId": 100,
    "fields": [
      {
        "name": "requeue",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.recover": {
    "classId": 60,
    "methodId": 110,
    "fields": [
      {
        "name": "requeue",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.recover-ok": {
    "classId": 60,
    "methodId": 111,
    "fields": [],
    "hasContent": false
  },
  "basic.nack": {
    "classId": 60,
    "methodId": 120,
    "fields": [
      {
        "name": "delivery-tag",
        "type": "longlong",
        "reserved": false
      },
      {
        "name": "multiple",
        "type": "bit",
        "reserved": false
      },
      {
        "name": "requeue",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.credit": {
    "classId": 60,
    "methodId": 200,
    "fields": [
      {
        "name": "consumer-tag",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "credit",
        "type": "long",
        "reserved": false
      },
      {
        "name": "drain",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.credit-ok": {
    "classId": 60,
    "methodId": 201,
    "fields": [
      {
        "name": "available",
        "type": "long",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "basic.credit-drained": {
    "classId": 60,
    "methodId": 202,
    "fields": [
      {
        "name": "consumer-tag",
        "type": "shortstr",
        "reserved": false
      },
      {
        "name": "credit-drained",
        "type": "long",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "tx.select": {
    "classId": 90,
    "methodId": 10,
    "fields": [],
    "hasContent": false
  },
  "tx.select-ok": {
    "classId": 90,
    "methodId": 11,
    "fields": [],
    "hasContent": false
  },
  "tx.commit": {
    "classId": 90,
    "methodId": 20,
    "fields": [],
    "hasContent": false
  },
  "tx.commit-ok": {
    "classId": 90,
    "methodId": 21,
    "fields": [],
    "hasContent": false
  },
  "tx.rollback": {
    "classId": 90,
    "methodId": 30,
    "fields": [],
    "hasContent": false
  },
  "tx.rollback-ok": {
    "classId": 90,
    "methodId": 31,
    "fields": [],
    "hasContent": false
  },
  "confirm.select": {
    "classId": 85,
    "methodId": 10,
    "fields": [
      {
        "name": "nowait",
        "type": "bit",
        "reserved": false
      }
    ],
    "hasContent": false
  },
  "confirm.select-ok": {
    "classId": 85,
    "methodId": 11,
    "fields": [],
    "hasContent": false
  }
} as const;
