# corebase-go

The Go client of a [Corebase](https://corebase.so) project: its database
through the REST API, Auth, Storage, Realtime, and moving data in from
another Postgres.

```bash
go get github.com/corebase-so/corebase-go
```

Go 1.23 or later. The only dependency is `github.com/coder/websocket`, for
Realtime.

## Connect

```go
import corebase "github.com/corebase-so/corebase-go"

client, err := corebase.NewClient("https://<ref>.corebase.so", os.Getenv("COREBASE_SERVICE_KEY"))
```

The address and keys are on the project's API keys page in the console.
The client acts with its key: the anon key gets what row level security lets
anyone have; the service_role key gets everything and belongs on servers
only. A `Client` is safe for many goroutines.

Options: `corebase.WithHTTPClient(hc)` (timeouts, proxies),
`corebase.WithHeader(k, v)`, `corebase.WithSchema("api")`,
`corebase.WithRealtimeErrors(fn)`.

## Database

```go
type Todo struct {
	ID    int64  `json:"id,omitempty"`
	Title string `json:"title"`
	Done  bool   `json:"done"`
}

var todos []Todo
res, err := client.From("todos").
	Select("id, title, done", postgrest.SelectOptions{Count: "exact"}).
	Eq("done", false).
	ILike("title", "%milk%").
	Order("id", &postgrest.OrderOptions{Descending: true}).
	Range(0, 19).
	ExecuteTo(ctx, &todos)
// *res.Count is the number of rows matched.

var one Todo
_, err = client.From("todos").Select("*").Eq("id", 1).Single().ExecuteTo(ctx, &one)
```

Filters: `Eq Neq Gt Gte Lt Lte Like ILike Is In Contains ContainedBy
Overlaps TextSearch Match Not Or Filter`; columns may be JSON paths
(`details->publisher->>name`). Modifiers: `Order Limit Range Single
MaybeSingle`. Embedded tables in `Select`: `"*, author:authors(name)"`.
Each method returns a new builder, so a builder can be kept and reused.

Writes return nothing unless `Select` asks for the rows written:

```go
_, err = client.From("todos").Insert(Todo{Title: "milk"}).Execute(ctx)

var created []Todo
_, err = client.From("todos").Insert([]Todo{{Title: "a"}, {Title: "b"}}).Select("*").ExecuteTo(ctx, &created)

_, err = client.From("credits").Upsert(row, postgrest.UpsertOptions{OnConflict: "user_id"}).Execute(ctx)
_, err = client.From("todos").Update(map[string]any{"done": true}).Eq("id", 1).Execute(ctx)
_, err = client.From("todos").Delete().Eq("id", 1).Execute(ctx)
```

A bulk insert or upsert gives a column a row leaves out its default (not
null); `DefaultToNull: true` turns that off.

Functions are called with POST:

```go
var n int
_, err = client.RPC("add_numbers", map[string]int{"a": 2, "b": 3}).ExecuteTo(ctx, &n)
```

Errors from the database are `*postgrest.Error` with Postgres's or the REST
API's code:

```go
var pe *postgrest.Error
if errors.As(err, &pe) && pe.Code == "23505" { /* already there */ }
```

## Acting for a user

A Go server usually gets a user's access token with each request (the
`Authorization` header the browser's Corebase SDK sends). To check who it is,
and to work with the database as them, so row level security applies:

```go
user, err := client.Auth.GetUser(ctx, accessToken) // asks the project; fails for a bad or expired token
asUser := client.WithAccessToken(accessToken)
_, err = asUser.From("todos").Select("*").ExecuteTo(ctx, &todos) // only their rows
```

A program that signs in itself keeps the session, renewed before it expires:

```go
session, err := client.Auth.SignInWithPassword(ctx, email, password)
me := client.WithSession(session, func(s *auth.Session) { save(s) }) // called with each renewed session
```

## Auth

```go
res, err := client.Auth.SignUp(ctx, auth.SignUpParams{Email: e, Password: p, Data: map[string]any{"name": "Ada"}})
// res.Session is set when the project confirms new users at once.
session, err := client.Auth.SignInWithPassword(ctx, email, password)
session, err = client.Auth.RefreshSession(ctx, session.RefreshToken)
user, err := client.Auth.UpdateUser(ctx, session.AccessToken, auth.UserAttributes{Password: "new"})
err = client.Auth.SignOut(ctx, session.AccessToken)
```

Google sign-in from a server, with PKCE:

```go
addr, verifier, err := client.Auth.OAuthURL("google", &auth.OAuthOptions{RedirectTo: "https://app.example.com/callback"})
// Send the user to addr and keep verifier (a cookie); on the callback:
session, err := client.Auth.ExchangeCodeForSession(ctx, r.URL.Query().Get("code"), verifier)
```

Two-factor (TOTP): `MFAEnroll`, `MFAChallengeAndVerify`, `MFAUnenroll`.

With the service_role key, `client.Auth.Admin()` manages users:
`CreateUser ListUsers GetUserByID UpdateUserByID DeleteUser GenerateLink
ListFactors DeleteFactor`. `GenerateLink` makes a sign-up, invite, magic or
recovery link without sending email, for the program to send itself; the
link's `HashedToken` signs the user in with `VerifyOTP`.

Errors are `*auth.Error` (`Status`, `Code` such as `invalid_credentials`,
`Message`).

## Storage

```go
files := client.Storage.From("avatars")
_, err := files.Upload(ctx, userID+"/avatar.png", f, &storage.FileOptions{ContentType: "image/png", Upsert: true})
r, err := files.Download(ctx, userID+"/avatar.png", nil) // an io.ReadCloser; close it
addr, err := files.CreateSignedURL(ctx, userID+"/avatar.png", time.Hour, nil)
list, err := files.List(ctx, userID, nil)
_, err = files.Remove(ctx, userID+"/avatar.png")
```

Uploads and downloads stream: a file is never held in memory whole. Also:
`Update Info Exists Move Copy CreateSignedURLs CreateSignedUploadURL
UploadToSignedURL PublicURL`, and buckets with `ListBuckets GetBucket
CreateBucket UpdateBucket EmptyBucket DeleteBucket`. Who may do what is
decided by row level security on `storage.objects`. Errors are
`*storage.Error`.

## Realtime

```go
ch := client.Realtime().Channel("todos").
	OnPostgresChanges(realtime.Changes{Event: "INSERT", Table: "todos", Filter: "list_id=eq.7"},
		func(c realtime.Change) { log.Printf("%s %s", c.Type, c.New) })
if err := ch.Subscribe(ctx); err != nil { ... }
defer client.Realtime().Close()
```

A table's changes are sent once Realtime is switched on for it (in the
console, the table in the Table editor, or Database → Publications), and
only the rows row level security lets the client's user read. The connection opens with the first
`Subscribe`; when it breaks it opens again and joins its channels again. A
renewed session's token is handed on by itself. Broadcast and presence are
not offered yet.

## Moving data in

`migrate` moves a Postgres database, a Supabase project's above all, into
the project: schema, rows and users, in one transaction on the project's
server. It needs a migration token from the dashboard (Database → Migrate
data → SDK); API keys cannot start one.

```go
target := migrate.Target{URL: "https://<ref>.corebase.so", Token: os.Getenv("COREBASE_MIGRATION_TOKEN")}
job, err := migrate.FromPostgres(ctx, target, "postgres://user:password@host:5432/postgres", &migrate.Options{
	OnCheck:    func(r *migrate.Report) { log.Printf("%d tables, room: %+v", len(r.Tables), r.Capacity) },
	OnProgress: func(j *migrate.Job, percent int) { log.Printf("%d%% %s", percent, j.Phase) },
})
```

It checks first and stops on anything that would stop the migration
(`*migrate.Error` with code `blocked`). Once started the migration does not
depend on this program; `migrate.Follow(ctx, target, "latest", opts)` takes
it up again from anywhere. Canceling ctx while `FromPostgres` runs cancels
the migration, and the project stays as it was. `SampleRows` copies a
sample that keeps every foreign key; `Incremental` brings a project
migrated before up to date just before switching over.

## Tests

`go test ./...` here needs nothing else. The tests against a running
project are in the Corebase repository, `test/compat/go`, run by
`test/compat/run.sh`.

This repository is a copy of the `sdk/go` directory of Corebase's main
repository, where changes are made.
