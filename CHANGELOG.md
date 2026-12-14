# Changelog

All notable changes to this project are documented in this file.

There is no v1 release yet: every release so far is a beta (`v0.x`), and the
API may still change between them.

## [Unreleased]

### Added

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

- **Breaking:** errcatalog: the catalog tables are renamed from
  `error_feature`/`error_general` to `rc_feature`/`rc_general`, because they
  also hold the success code. Rename the tables in every consuming service.
- **Breaking:** middleware: successful REST bodies are now the envelope, not the
  bare response message. Clients read the payload from `data`.
- **Breaking:** middleware: extra error fields from `apperror.WithData` are
  rendered under `data` instead of at the top level of the problem document.
