module Bank.Tests.ApiTests

open System
open System.Net.Http
open System.Text
open System.Text.Json
open Microsoft.AspNetCore.Builder
open Microsoft.AspNetCore.Hosting
open Microsoft.AspNetCore.TestHost
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.Logging
open Expecto

type private Response =
    { Status: int
      Body: JsonElement
      Headers: Headers.HttpResponseHeaders }

/// Aplikace na TestServeru (bez síťového portu).
type private Server() =
    let app =
        let builder = WebApplication.CreateBuilder()
        builder.WebHost.UseTestServer() |> ignore
        builder.Logging.ClearProviders() |> ignore
        Bank.Api.Program.configureServices builder.Services
        let app = builder.Build()
        Bank.Api.Program.configureApp (Bank.BankApp.inMemory ()) app
        app.Start()
        app

    let client = app.GetTestClient()

    member _.Send(method: HttpMethod, url: string, ?body: string, ?headers: (string * string) list) =
        use request = new HttpRequestMessage(method, url)

        match body with
        | Some text -> request.Content <- new StringContent(text, Encoding.UTF8, "application/json")
        | None -> ()

        for name, value in defaultArg headers [] do
            request.Headers.TryAddWithoutValidation(name, value) |> ignore

        let response = client.SendAsync(request).Result
        let text = response.Content.ReadAsStringAsync().Result

        { Status = int response.StatusCode
          Body =
            match response.Content.Headers.ContentType with
            | null -> JsonDocument.Parse("null").RootElement
            | contentType when contentType.MediaType = "application/json" -> JsonDocument.Parse(text).RootElement
            | _ -> JsonDocument.Parse("null").RootElement
          Headers = response.Headers }

    member this.Post(url, body, ?headers) =
        this.Send(HttpMethod.Post, url, body, defaultArg headers [])

    member this.Get(url) = this.Send(HttpMethod.Get, url)

    member this.OpenAccount(owner: string, deposit: decimal) =
        let id =
            this.Post("/accounts", $"""{{"owner":"{owner}"}}""").Body.GetProperty("id").GetString()

        if deposit > 0m then
            this.Post($"/accounts/{id}/deposits", $"""{{"amount":{deposit}}}""") |> ignore

        id

    member this.Balance(id: string) =
        this.Get($"/accounts/{id}").Body.GetProperty("balance").GetDecimal()

    interface IDisposable with
        member _.Dispose() =
            client.Dispose()
            (app :> IDisposable).Dispose()

let private str (e: JsonElement) (name: string) = e.GetProperty(name).GetString()

[<Tests>]
let tests =
    testList
        "HTTP API"
        [ testCase "open, deposit, transfer and read balances"
          <| fun () ->
              use server = new Server()
              let created = server.Post("/accounts", """{"owner":"Alice"}""")
              Expect.equal created.Status 201 "created"
              let alice = str created.Body "id"
              let bob = server.OpenAccount("Bob", 0m)

              let deposit = server.Post($"/accounts/{alice}/deposits", """{"amount":100.50}""")
              Expect.equal deposit.Status 200 "deposit"
              Expect.equal (deposit.Body.GetProperty("balance").GetDecimal()) 100.50m "balance after deposit"

              let transfer =
                  server.Post("/transfers", $"""{{"from":"{alice}","to":"{bob}","amount":40}}""")

              Expect.equal transfer.Status 200 "transfer"
              Expect.equal (str transfer.Body "status") "completed" "status"
              Expect.equal (server.Balance alice) 60.50m "alice"
              Expect.equal (server.Balance bob) 40m "bob"

              let all = server.Get "/accounts"
              Expect.equal (all.Body.GetProperty("total").GetDecimal()) 100.50m "total"
              Expect.equal (all.Body.GetProperty("accounts").GetArrayLength()) 2 "two accounts"

          testCase "business rule violations return 422 with an error code"
          <| fun () ->
              use server = new Server()
              let alice = server.OpenAccount("Alice", 10m)
              let response = server.Post($"/accounts/{alice}/withdrawals", """{"amount":11}""")
              Expect.equal response.Status 422 "status"
              Expect.equal (str response.Body "error") "insufficient_funds" "code"

          testCase "unknown accounts return 404, invalid JSON 400"
          <| fun () ->
              use server = new Server()
              Expect.equal (server.Get "/accounts/nope").Status 404 "get"
              Expect.equal (server.Post("/accounts/nope/deposits", """{"amount":1}""")).Status 404 "deposit"
              let alice = server.OpenAccount("Alice", 0m)
              Expect.equal (server.Post($"/accounts/{alice}/deposits", "{oops")).Status 400 "bad json"

          testCase "If-Match with a stale version returns 409"
          <| fun () ->
              use server = new Server()
              let alice = server.OpenAccount("Alice", 0m)

              let first =
                  server.Post($"/accounts/{alice}/deposits", """{"amount":5}""", [ "If-Match", "\"1\"" ])

              Expect.equal first.Status 200 "matching version"
              Expect.equal (first.Headers.ETag.Tag) "\"2\"" "new ETag"

              let stale =
                  server.Post($"/accounts/{alice}/deposits", """{"amount":5}""", [ "If-Match", "\"1\"" ])

              Expect.equal stale.Status 409 "stale version"
              Expect.equal (stale.Body.GetProperty("actualVersion").GetInt64()) 2L "actual version"
              Expect.equal (server.Balance alice) 5m "second deposit was not applied"

          testCase "transfer to a frozen account is compensated"
          <| fun () ->
              use server = new Server()
              let alice = server.OpenAccount("Alice", 50m)
              let bob = server.OpenAccount("Bob", 0m)
              server.Post($"/accounts/{bob}/freeze", """{"reason":"audit"}""") |> ignore

              let transfer =
                  server.Post("/transfers", $"""{{"from":"{alice}","to":"{bob}","amount":20}}""")

              Expect.equal transfer.Status 422 "status"
              Expect.equal (str transfer.Body "status") "compensated" "outcome"
              Expect.equal (server.Balance alice) 50m "money returned"
              let status = server.Get($"""/transfers/{str transfer.Body "transferId"}""")
              Expect.equal (str status.Body "status") "compensated" "stored outcome"

              let kinds =
                  [ for e in server.Get($"/accounts/{alice}/history").Body.GetProperty("entries").EnumerateArray() ->
                        str e "kind" ]

              Expect.equal kinds [ "opened"; "deposit"; "transfer_out"; "transfer_refund" ] "history"

          testCase "Idempotency-Key makes a retried transfer safe"
          <| fun () ->
              use server = new Server()
              let alice = server.OpenAccount("Alice", 50m)
              let bob = server.OpenAccount("Bob", 0m)
              let body = $"""{{"from":"{alice}","to":"{bob}","amount":20}}"""

              for _ in 1..3 do
                  server.Post("/transfers", body, [ "Idempotency-Key", "order-42" ]) |> ignore

              Expect.equal (server.Balance alice, server.Balance bob) (30m, 20m) "moved once"

          testCase "health endpoint"
          <| fun () ->
              use server = new Server()
              Expect.equal (server.Send(HttpMethod.Get, "/health")).Status 200 "ok" ]
