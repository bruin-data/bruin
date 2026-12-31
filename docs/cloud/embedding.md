# Embed Dashboards and Data Apps

Show a Bruin dashboard or data app inside your own site. Your visitors don't need a Bruin account.

Your server asks Bruin for a link that works for 20 minutes, and your page opens it in an iframe. Using a coding agent? Give it [this prompt](#let-your-coding-agent-do-it).

## 1. Create a client

Only an **Organization Admin** can create a client.

1. Go to **Team Settings → Embedding & links** and click **New client**.

   ![Embedding & links in Team Settings](/cloud/embedding/01-settings.png)

2. Give it a name and add the sites that will show the embed, such as `https://panel.example.com`. Click **Create**.
3. Copy the client ID and the client secret. The secret is shown only once.

   ![The client ID and the client secret](/cloud/embedding/02-client-secret.png)

4. Save them on your server as `BRUIN_EMBED_CLIENT_ID` and `BRUIN_EMBED_CLIENT_SECRET`.

::: warning Keep the secret on your server
It opens every dashboard and data app of your team. Never put it in browser code, a mobile app, or a repository. If it leaks, revoke the client.
:::

## 2. Get a link on your server

The dashboard ID is the number in its address: `/dashboards/42`. Try it with curl, then add an endpoint to your server. It is one request, so any language works:

::: code-group

```bash [curl]
curl https://cloud.getbruin.com/oauth/token \
  -H "Content-Type: application/json" \
  -d @- <<JSON
{
  "grant_type": "client_credentials",
  "client_id": "$BRUIN_EMBED_CLIENT_ID",
  "client_secret": "$BRUIN_EMBED_CLIENT_SECRET",
  "dashboard_id": 42
}
JSON

# {"embed_url": "https://embed.getbruin.app/?token=...", ...}
```

```python [Python]
# Flask
import os
import requests

@app.get("/api/bruin-embed")
@can_see_report  # your own check: signed in, and may see this dashboard
def bruin_embed():
    response = requests.post("https://cloud.getbruin.com/oauth/token", json={
        "grant_type": "client_credentials",
        "client_id": os.environ["BRUIN_EMBED_CLIENT_ID"],
        "client_secret": os.environ["BRUIN_EMBED_CLIENT_SECRET"],
        "dashboard_id": 42,
        # "filters": {"customer_id": current_user.customer_id},  # see step 4
    }, timeout=30)
    if not response.ok:
        app.logger.error("Bruin embed: %s", response.text)
        return "", 502

    url = response.json()["embed_url"]
    return {"url": url}, {"Cache-Control": "no-store"}
```

```js [Node.js]
// Express. canSeeReport is your own check: signed in, and may see this dashboard.
app.get('/api/bruin-embed', canSeeReport, async (req, res) => {
  const response = await fetch('https://cloud.getbruin.com/oauth/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      grant_type: 'client_credentials',
      client_id: process.env.BRUIN_EMBED_CLIENT_ID,
      client_secret: process.env.BRUIN_EMBED_CLIENT_SECRET,
      dashboard_id: 42,
      // filters: { customer_id: req.user.customerId }, // see step 4
    }),
  });
  if (!response.ok) {
    console.error('Bruin embed:', await response.text());
    return res.sendStatus(502);
  }

  const { embed_url } = await response.json();
  res.set('Cache-Control', 'no-store').json({ url: embed_url });
});
```

```php [PHP]
// Laravel. Add the client ID and secret to config/services.php first.
Route::get('/api/bruin-embed', function () {
    $response = Http::timeout(30)->post('https://cloud.getbruin.com/oauth/token', [
        'grant_type' => 'client_credentials',
        'client_id' => config('services.bruin_embed.client_id'),
        'client_secret' => config('services.bruin_embed.client_secret'),
        'dashboard_id' => 42,
        // 'filters' => ['customer_id' => auth()->user()->customer_id], // see step 4
    ]);
    if ($response->failed()) {
        Log::error('Bruin embed: '.$response->body());
        abort(502);
    }

    return response()->json(['url' => $response['embed_url']])
        ->header('Cache-Control', 'no-store');
})->middleware(['auth', 'can:see-report']); // your own check: may see this dashboard
```

```ruby [Ruby]
# Rails. In config/routes.rb: get "/api/bruin-embed", to: "bruin_embeds#show"
require "net/http"

class BruinEmbedsController < ApplicationController
  before_action :authenticate_user!, :check_report_access! # your own check: may see this dashboard

  def show
    bruin = Net::HTTP.post(URI("https://cloud.getbruin.com/oauth/token"), {
      grant_type: "client_credentials",
      client_id: ENV.fetch("BRUIN_EMBED_CLIENT_ID"),
      client_secret: ENV.fetch("BRUIN_EMBED_CLIENT_SECRET"),
      dashboard_id: 42,
      # filters: { customer_id: current_user.customer_id }, # see step 4
    }.to_json, "Content-Type" => "application/json")
    unless bruin.is_a?(Net::HTTPSuccess)
      logger.error("Bruin embed: #{bruin.body}")
      return head :bad_gateway
    end

    response.headers["Cache-Control"] = "no-store"
    render json: { url: JSON.parse(bruin.body)["embed_url"] }
  end
end
```

```go [Go]
// http.HandleFunc("GET /api/bruin-embed", canSeeReport(bruinEmbed))
// canSeeReport is your own check: signed in, and may see this dashboard.
func bruinEmbed(w http.ResponseWriter, r *http.Request) {
    payload, _ := json.Marshal(map[string]any{
        "grant_type":    "client_credentials",
        "client_id":     os.Getenv("BRUIN_EMBED_CLIENT_ID"),
        "client_secret": os.Getenv("BRUIN_EMBED_CLIENT_SECRET"),
        "dashboard_id":  42,
        // "filters": map[string]any{"customer_id": customerID}, // see step 4
    })
    client := http.Client{Timeout: 30 * time.Second}
    response, err := client.Post("https://cloud.getbruin.com/oauth/token", "application/json", bytes.NewReader(payload))
    if err != nil {
        log.Println("Bruin embed:", err)
        w.WriteHeader(http.StatusBadGateway)
        return
    }
    defer response.Body.Close()

    body, _ := io.ReadAll(response.Body)
    var link struct {
        EmbedURL string `json:"embed_url"`
    }
    if response.StatusCode != http.StatusOK || json.Unmarshal(body, &link) != nil {
        log.Printf("Bruin embed: %s", body)
        w.WriteHeader(http.StatusBadGateway)
        return
    }

    w.Header().Set("Content-Type", "application/json")
    w.Header().Set("Cache-Control", "no-store")
    json.NewEncoder(w).Encode(map[string]string{"url": link.EmbedURL})
}
```

```java [Java]
// Spring Boot
@RestController
class BruinEmbedController {
    private static final Logger log = LoggerFactory.getLogger(BruinEmbedController.class);
    private final RestClient bruin = RestClient.create("https://cloud.getbruin.com");

    @GetMapping("/api/bruin-embed")
    ResponseEntity<?> embed(Principal user) {
        // your own check: signed in, and may see this dashboard
        if (user == null || !canSeeReport(user)) return ResponseEntity.status(403).build();

        try {
            var body = bruin.post().uri("/oauth/token")
                .contentType(MediaType.APPLICATION_JSON)
                .body(Map.of(
                    "grant_type", "client_credentials",
                    "client_id", System.getenv("BRUIN_EMBED_CLIENT_ID"),
                    "client_secret", System.getenv("BRUIN_EMBED_CLIENT_SECRET"),
                    // "filters", Map.of("customer_id", customerId), // see step 4
                    "dashboard_id", 42))
                .retrieve()
                .body(Map.class);
            return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .body(Map.of("url", body.get("embed_url")));
        } catch (RestClientResponseException e) {
            log.error("Bruin embed: {}", e.getResponseBodyAsString());
            return ResponseEntity.status(502).build();
        }
    }
}
```

```csharp [C#]
// ASP.NET Core. Needs builder.Services.AddHttpClient().
app.MapGet("/api/bruin-embed", async (IHttpClientFactory clients, HttpContext context) =>
{
    var response = await clients.CreateClient().PostAsJsonAsync("https://cloud.getbruin.com/oauth/token", new
    {
        grant_type = "client_credentials",
        client_id = Environment.GetEnvironmentVariable("BRUIN_EMBED_CLIENT_ID"),
        client_secret = Environment.GetEnvironmentVariable("BRUIN_EMBED_CLIENT_SECRET"),
        dashboard_id = 42,
        // filters = new { customer_id = customerId }, // see step 4
    });
    if (!response.IsSuccessStatusCode)
    {
        app.Logger.LogError("Bruin embed: {Error}", await response.Content.ReadAsStringAsync());
        return Results.StatusCode(502);
    }

    var body = await response.Content.ReadFromJsonAsync<JsonElement>();
    context.Response.Headers.CacheControl = "no-store";
    return Results.Ok(new { url = body.GetProperty("embed_url").GetString() });
}).RequireAuthorization("CanSeeReport"); // your own policy: may see this dashboard
```

```rust [Rust]
// Axum. ReportViewer is your own check: an extractor that refuses visitors who may not see this dashboard.
async fn bruin_embed(user: ReportViewer) -> Result<impl IntoResponse, StatusCode> {
    let response = reqwest::Client::new()
        .post("https://cloud.getbruin.com/oauth/token")
        .timeout(Duration::from_secs(30))
        .json(&json!({
            "grant_type": "client_credentials",
            "client_id": env::var("BRUIN_EMBED_CLIENT_ID").unwrap(),
            "client_secret": env::var("BRUIN_EMBED_CLIENT_SECRET").unwrap(),
            "dashboard_id": 42,
            // "filters": { "customer_id": user.customer_id }, // see step 4
        }))
        .send()
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    if !response.status().is_success() {
        eprintln!("Bruin embed: {}", response.text().await.unwrap_or_default());
        return Err(StatusCode::BAD_GATEWAY);
    }

    let body: Value = response.json().await.map_err(|_| StatusCode::BAD_GATEWAY)?;
    Ok(([(header::CACHE_CONTROL, "no-store")], Json(json!({ "url": body["embed_url"] }))))
}
```

```elixir [Elixir]
# Phoenix, with the Req package. Put the route behind your own check that the visitor
# is signed in and may see this dashboard:
# get "/api/bruin-embed", BruinEmbedController, :show
defmodule MyAppWeb.BruinEmbedController do
  use MyAppWeb, :controller
  require Logger

  def show(conn, _params) do
    response =
      Req.post!("https://cloud.getbruin.com/oauth/token",
        receive_timeout: 30_000,
        json: %{
          grant_type: "client_credentials",
          client_id: System.fetch_env!("BRUIN_EMBED_CLIENT_ID"),
          client_secret: System.fetch_env!("BRUIN_EMBED_CLIENT_SECRET"),
          # filters: %{customer_id: conn.assigns.current_user.customer_id}, # see step 4
          dashboard_id: 42
        }
      )

    if response.status == 200 do
      conn
      |> put_resp_header("cache-control", "no-store")
      |> json(%{url: response.body["embed_url"]})
    else
      Logger.error("Bruin embed: #{inspect(response.body)}")
      send_resp(conn, 502, "")
    end
  end
end
```

```blood [Blood]
// Blood is pre-alpha, so this may need changes in newer versions. Written for 0.0.28.
// can_see_report is your own check: signed in, and may see this dashboard. Add the packages http and tls.awslc.
namespace app

@derive(std.Json)
struct LinkRequest { grant_type: str, client_id: str, client_secret: str, dashboard_id: u64 }

@derive(std.Json)
struct Embed { embed_url: str }

@derive(std.Json)
struct Link { url: str }

fn embed_url() -> str needs { http.Client, std.sys.Env } fails { http.ClientError } {
    let body = LinkRequest {
        grant_type: "client_credentials",
        client_id: std.sys.Env.var("BRUIN_EMBED_CLIENT_ID") ?? "",
        client_secret: std.sys.Env.var("BRUIN_EMBED_CLIENT_SECRET") ?? "",
        dashboard_id: 42,
    }
    let request = http.ClientRequest.post("https://cloud.getbruin.com/oauth/token")
        .with_json_body(std.json.encode(body))
    http.Client.execute(request)?.filter_status_ok()?.json<Embed>()?.embed_url
}

layer Site: http.App needs { http.Client, std.sys.Env, std.sys.Stdio } {
    fn routes(mut b: http.RouterBuilder) fails { http.RouteConflict } {
        b.add(.Get, "/api/bruin-embed", 0)?
    }

    fn handle(mut req: http.Request) -> http.Response {
        if http.unmatched_response(req) is .Some(answer) { return answer }
        if !can_see_report(req) { return http.Response.empty(403) }

        try {
            let url = embed_url()?
            http.Response.json(200, Link { url }).with_header("Cache-Control", "no-store")
        } catch {
            e => {
                std.sys.Stdio.eprintln("Bruin embed: ${e.describe()}")
                http.Response.empty(502)
            }
        }
    }
}

pub fn main() fails { std.sys.IoError, http.RouteConflict } {
    provide { std.sys.Host, tls.awslc.Sys, tls.awslc.Live, http.DnsLookup, http.ClientFetch(http.ClientFetchConfig.default()), Site } {
        http.serve(8080)?
    }
}
```

:::

For a data app, send `data_app_id` instead of `dashboard_id`. Its ID is in its address too: `/data-apps/42/build`.

Bruin doesn't know who your visitors are, and anyone who has the link can open it until it expires. Before you ask for a link, check that the visitor is signed in **and may see this dashboard**. Don't store, log, or email links.

## 3. Show it on your page

```html
<iframe id="report" title="Report" style="width: 100%; height: 700px; border: 0"></iframe>

<script type="module">
  const frame = document.getElementById('report');
  const getUrl = async () => {
    try {
      const response = await fetch('/api/bruin-embed');
      return response.ok ? (await response.json()).url : null;
    } catch {
      return null;
    }
  };

  const url = await getUrl();
  if (url) frame.src = url;
  else frame.replaceWith('The report could not be loaded.');

  // After 20 minutes the embed asks for a new link. The visitor keeps their filters.
  window.addEventListener('message', async (event) => {
    if (event.source !== frame.contentWindow || event.data?.type !== 'bruin-embed:expired') return;
    const url = await getUrl();
    if (url) frame.contentWindow.postMessage({ type: 'bruin-embed:renewed', url }, 'https://embed.getbruin.app');
  });
</script>
```

**Iframe stays empty?** Your site may send a `Content-Security-Policy` header, which lists what the browser may load. Add `https://embed.getbruin.app` to its `frame-src`.

## 4. Show each customer only their own data

If a dashboard holds data of several customers, lock the filter that separates them. Add `filters` to the request in step 2, with the filter names of your dashboard:

```json
{
  "dashboard_id": 42,
  "filters": {
    "customer_id": "1042",
    "city": ["Berlin", "Paris"],
    "date": { "start": "2026-01-01", "end": "2026-12-31" }
  }
}
```

A filter you send is locked, and the visitor doesn't see it. A filter you don't send stays on the page, and the visitor can change it.

::: warning
Without the filter, every visitor can see every customer's data. Take its value from the signed-in user on your server, never from the browser.
:::

Every chart should use the locked filter in its query. A chart that doesn't still loads, with the same rows for every visitor, and the embed marks it **Not fully filtered**. The token response lists these charts in `warnings`, so your server can catch them:

```json
{
  "embed_url": "https://embed.getbruin.app/?token=...",
  "warnings": [
    "The chart 'Revenue by region' doesn't filter every table it reads by 'customer_id', so it may show data outside that filter."
  ]
}
```

`warnings` is empty when every chart narrows its rows by the locked filters.

::: danger
When you lock a filter to keep one customer's data apart, a non-empty `warnings` means a chart on that dashboard may show **other customers' data**. The link is still returned, so your server has to check `warnings` itself: if it isn't empty, don't serve the embed — log it and fix the chart or the dashboard first. Checking the HTTP status is not enough.
:::

Before you go live, open the embed as one customer and check every chart.

Data apps can't lock filters.

## If something goes wrong

A failed request returns a `hint` that says what to change:

```json
{
  "error": "invalid_request",
  "hint": "This dashboard has no filter named 'country'. Its filters: customer_id, city, date."
}
```

- **What can't be embedded:** anything that isn't published or that runs on a personal connection, dashboards that come from a repository, and data apps that make outbound requests.
- **"This view has expired":** your page didn't send a new link. Check the `message` listener in step 3.
- **"Too many requests":** one link can load data 120 times a minute.
- **Changing the secret:** a team can have two clients. Create the second, switch your server to it, then revoke the first.

## Let your coding agent do it

Set the two environment variables first. The prompt doesn't contain the secret.

::: details Copy the prompt

```text
Embed a Bruin dashboard in this site. Follow https://getbruin.com/docs/bruin/cloud/embedding.html

Before you write code, ask me:
- the id of the dashboard or data app, and which page it goes on
- whether it holds data of more than one customer. If it does, ask which dashboard filter separates them, and always send it in "filters" with a value from the signed-in user on the server. Data apps can't lock filters, so don't embed one that holds data of several customers.

Rules:
- BRUIN_EMBED_CLIENT_ID and BRUIN_EMBED_CLIENT_SECRET are already set in the environment. Read them only in server code. Never print them, log them, write them into a file, or send them to the browser.
- The server endpoint checks that the visitor is signed in and may see this dashboard before it asks Bruin for a link. It returns only { "url": embed_url }.
- Ask for a new link on every page load. Don't store or log links.
- Answer the iframe's "bruin-embed:expired" message with a new link, as in the docs. Don't change the iframe's src, that would reset the visitor's filters.
- If the site sends a Content-Security-Policy, allow https://embed.getbruin.app in frame-src.
- If the request fails, show a short message instead of the iframe, and log only the error and hint.
- If you locked a filter to separate customers, treat a non-empty "warnings" in the token response as a failure: don't show the embed, log the warnings. An empty "warnings" is fine.
```

:::
