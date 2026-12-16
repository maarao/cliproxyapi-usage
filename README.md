# cliproxyapi-usage

Usage history and a dashboard for [CLIProxyAPI](https://github.com/router-for-me/CLIProxyAPI).

CLIProxyAPI v8 publishes one usage record per request
to a queue that readers drain destructively and that expires after
`redis-usage-queue-retention-seconds`. This service drains that queue into
SQLite every few seconds and serves:

- `/`: a dashboard of tokens or requests over time by client, plus totals by
  client, upstream account and model, and recent failures (last 24h/7d/30d/90d).
  Input is split like T3 Code and CodexBar do: uncached input, cache reads and
  cache writes (Claude reports writes only inside its total), so the four token
  columns plus output always add up to the total.
- estimated cost at API list prices, priced like T3 Code: each model's uncached
  input, cache reads, cache writes and output at their own rates from
  [LiteLLM's price table](https://github.com/BerriAI/litellm), plus what caching
  saved. Upstream subscriptions are not billed this way, so it is what the
  traffic would cost on the API. `--prices-url ''` turns it off.
- account limit cards (each window as a bar of what is left, with a pace tick)
  when reset-aware priority is on (below)
- `/api/summary?range=24h|7d|30d|90d&metric=tokens|requests`: the same data as JSON
- `/healthz`

It is one Python file with no dependencies beyond the standard library.

## Requirements on the proxy

Use CLIProxyAPI with the [v8 management API](https://github.com/router-for-me/CLIProxyAPI/blob/v8.1.28/internal/api/server_management_v8.go).
Pass the proxy origin to `--proxy-url`. The collector adds `/v8/management`.

In the v8 config, set `management.secret-key` and enable
`management.allow-remote` if the collector connects from another address.
Under `observability.usage`, set `usage-statistics-enabled: true` and make
`redis-usage-queue-retention-seconds` long enough to cover collector downtime
(up to 3600 seconds).

| Operation | Route under `/v8/management` |
| --- | --- |
| Drain usage into SQLite | `GET /observability/usage/queue?count=500` |
| Read account labels and priorities | `GET /credentials` |
| Read quota windows with the selected account | `POST /requests/api-call` |
| Update changed priorities | `PATCH /credentials/fields` |

Only the last two operations require reset-aware priority. Keep a single
queue reader. Even a manual GET removes records from the queue.

## Reset-aware priority (optional)

CLIProxyAPI has no routing strategy that looks at rate-limit resets, but it
prefers higher-`priority` credentials for new sessions. With `--prioritize`,
the service reads each Claude and Codex account's quota windows every few
minutes and sets priorities for each provider in this order.

1. accounts that are usable come first: not limited, under
   `--short-window-limit` (default 90%) of the short window (e.g. Claude's
   5-hour window), with weekly allowance left;
2. among those, the soonest weekly reset wins, so allowance that would expire
   unused gets spent first;
3. the rest follow, soonest to become usable first.

Only changed priorities are written. If any account of a provider cannot be
read, that provider is left alone for the round. Established sessions keep
their account (session affinity), and exhausted accounts still fail over. This
overwrites hand-set priorities on Claude and Codex credentials.

## Privacy

Raw client API keys are never stored: each record keeps only the SHA-256 of its
key. Give clients names by mapping that hash (or a prefix of it) to a label:

```sh
printf %s "$CLIENT_KEY" | sha256sum
```

## NixOS

```nix
{
  inputs.cliproxyapi-usage.url = "github:maarao/cliproxyapi-usage";
  # in your nixosSystem modules:
  #   cliproxyapi-usage.nixosModules.default
}
```

```nix
services.cliproxyapi-usage = {
  enable = true;
  user = "cliproxyapi";                      # any user that can read the key file
  managementKeyFile = "/var/lib/cliproxyapi/management.key";
  proxyUrl = "http://127.0.0.1:8317";
  labels = { "48ff0700cad2" = "Alice"; "6a8f36647d26" = "Bob"; };
  listenAddress = "100.64.0.1";              # e.g. a Tailscale address
  openFirewallInterfaces = [ "tailscale0" ];
  prioritize.enable = true;                  # optional, see above
};
```

The dashboard has no authentication of its own; bind it to loopback or a
private network.

## Running directly

```sh
./cliproxyapi_usage.py --management-key-file key.txt --proxy-url http://127.0.0.1:8317 \
  --db usage.db --labels-file labels.json --listen 127.0.0.1 --port 8318
python3 -m unittest -v test_cliproxyapi_usage
```
