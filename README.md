# boxide

Rust + pnpm monorepo for **RBEP v1** (Remote Boxide Exec Protocol), the native host filesystem engine (`boxide-fs`), and its Node.js / Bun bindings (`boxide-js`).

## Contents

```text
boxide/
├── proto/
│   ├── buf.yaml               # Buf lint & breaking-change config
│   ├── buf.gen.yaml           # TypeScript codegen template
│   └── rbep/v1/               # RBEP v1 Protobuf schemas (session, exec, fs)
├── crates/
│   ├── boxide-proto/          # Generated Rust wire types (`prost`)
│   ├── boxide-fs/             # Host filesystem engine & RBEP §7 capabilities
│   └── boxide-napi/           # Native N-API addon (`cdylib`)
├── js/
│   └── packages/
│       └── boxide-js/         # `boxide-js` npm package
└── docs/
```

## Development

```sh
just rust-check
just proto-lint
just proto-gen
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
