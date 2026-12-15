# Changelog

All notable changes to this project are documented in this file.

There is no v1 release yet: every release so far is a beta (`v0.x`), and the
API may still change between them.

## [Unreleased]

### Added

- httpapi: REST delivery without grpc-gateway. `NewRouter` builds a chi
  router with request id, tracing, logging, envelope, recovery and caller
  allowlist middleware; `Renderer` renders the success envelope and RFC 7807
  errors with the same rules as the gateway; `Envelope` completes the success
  envelope around handlers (e.g. an oapi-codegen strict server);
  `CallerAllowlist` rejects mTLS peers outside the REST port allowlist with
  HTTP 403 and `ERR-ACCESS-001`; `Authenticate` verifies bearer tokens.
- grpc: `RunnerConfig.HTTPHandler`; `GRPCServer` is now optional, so a
  REST-only service runs without a gRPC server.
- middleware: `ClientAppError` (unary client interceptor) and `UpstreamError`
  convert errors from calls to other services into `*apperror.Error`. Upstream
  business errors keep their code, client code and extra data; other failures
  become `apperror.Internal`.
- middleware: `GatewayOptions` wraps successful REST responses in an envelope
  with `code`, `code_client`, `title`, `detail` and the response message under
  `data`. `title`/`detail` are resolved from the catalog for the success code.
  Configure the codes with `GatewayConfig.SuccessCode` and `SuccessClientCode`
  (default `00`).

### Changed

- Deprecated: `middleware.GatewayOptions`, `grpc.NewGatewayMux`,
  `grpc.NewLoopbackClient` and `RunnerConfig.GatewayHandler` (use
  `HTTPHandler`). REST is served by `httpapi` instead of grpc-gateway.
- **Breaking:** errcatalog: the catalog tables are renamed from
  `error_feature`/`error_general` to `rc_feature`/`rc_general`, because they
  also hold the success code. Rename the tables in every consuming service.
- **Breaking:** middleware: successful REST bodies are now the envelope, not the
  bare response message. Clients read the payload from `data`.
- **Breaking:** middleware: extra error fields from `apperror.WithData` are
  rendered under `data` instead of at the top level of the problem document.
