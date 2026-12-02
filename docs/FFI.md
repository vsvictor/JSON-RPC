# FFI

`json-rpc-ffi` викликає наявний `RpcClient` фасаду. `call` має сигнатуру етапу 7
і повертає JSON значення термінального success:

```text
fn call(&self, method: String, params_json: Option<String>) -> Result<String, FfiError>
```

## negotiate

```text
fn negotiate(&self, preference_json: String) -> Result<String, FfiError>
```

`preference_json` — один JSON-об'єкт переваги діалекту. `StayV2` не шле
`rpc.negotiate` і повертає `{"dialect":"2.0"}`. `Offer` піднімає наявний клієнт:
стартовий документ лишається `"jsonrpc":"2.0"` з методом `rpc.negotiate`.
Повернений текст — об'єкт `result` цієї відповіді, без конверта. Відповідь
`-32601` лишається на `"2.0"`.

## request_observed

```text
trait StreamHandler: Send + Sync {
    fn on_event(&self, event_json: String);
}

fn request_observed(
    &self,
    method: String,
    params_json: Option<String>,
    options_json: Option<String>,
    handler: Arc<dyn StreamHandler>,
) -> Result<(), FfiError>
```

Кожен `CallEvent` приходить в `on_event` одним JSON-об'єктом. Рядок результату
з `Result` не повертається. `Ok(())` — після термінальної події.

## Носії

Linux і Android лишають сокет ядра для UDP-Lite і DCCP. macOS і Windows лишають
носій крейта.

`sctp` і `ws-sctp` доступні лише на Linux і Android.
