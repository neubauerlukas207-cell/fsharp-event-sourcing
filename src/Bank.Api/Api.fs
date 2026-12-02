/// HTTP API (Giraffe). Zápisy jdou přes příkazy a agregát, čtení
/// zůstatků a historie přes projekce (CQRS).
module Bank.Api.Api

open System
open Microsoft.AspNetCore.Http
open Giraffe
open Bank.Domain
open Bank.Transfer
open Bank.AccountService
open Bank.TransferSaga
open Bank.Projections
open Bank.BankApp

[<CLIMutable>]
type OpenAccountRequest = { Owner: string }

[<CLIMutable>]
type AmountRequest = { Amount: decimal }

[<CLIMutable>]
type FreezeRequest = { Reason: string }

[<CLIMutable>]
type TransferRequest =
    { From: string
      To: string
      Amount: decimal }

let private respondError (status: int) (code: string) (message: string) : HttpHandler =
    setStatusCode status >=> json {| error = code; message = message |}

let private commandError (error: CommandError) : HttpHandler =
    match error with
    | Rejected AccountNotOpened -> respondError 404 "account_not_found" (DomainError.describe AccountNotOpened)
    | Rejected e -> respondError 422 (DomainError.code e) (DomainError.describe e)
    | ConcurrencyConflict(expected, actual) ->
        setStatusCode 409
        >=> json
                {| error = "concurrency_conflict"
                   message = CommandError.describe error
                   expectedVersion = expected
                   actualVersion = actual |}

let private etag (version: int64) = setHttpHeader "ETag" $"\"{version}\""

let private accountJson (id: string) (owner: string) (balance: decimal) (frozen: bool) (version: int64) =
    {| id = id
       owner = owner
       balance = balance
       frozen = frozen
       version = version |}

let private stateJson (id: string) (state: AccountState) (version: int64) =
    match state with
    | Opened account -> accountJson id account.Owner account.Balance account.Frozen version
    | NotOpened -> accountJson id "" 0m false version

/// Hlavička If-Match nese verzi účtu, kterou klient viděl.
let private expectedVersion (ctx: HttpContext) : Result<int64 option, string> =
    match ctx.TryGetRequestHeader "If-Match" with
    | None -> Ok None
    | Some raw ->
        match Int64.TryParse(raw.Trim().TrimStart('W', '/').Trim('"')) with
        | true, version -> Ok(Some version)
        | false, _ -> Error "If-Match must contain the account version, e.g. \"3\""

let private withBody<'T> (handler: 'T -> HttpHandler) : HttpHandler =
    fun next ctx ->
        task {
            let! body =
                task {
                    try
                        let! value = ctx.BindJsonAsync<'T>()
                        return if isNull (box value) then None else Some value
                    with _ ->
                        return None
                }

            match body with
            | Some value -> return! handler value next ctx
            | None -> return! respondError 400 "invalid_body" "the request body is not valid JSON" next ctx
        }

let private runCommand (app: BankApp) (id: string) (command: AccountCommand) : HttpHandler =
    fun next ctx ->
        match expectedVersion ctx with
        | Error message -> respondError 400 "invalid_if_match" message next ctx
        | Ok expected ->
            match app.Accounts.Execute(AccountId id, command, ?expectedVersion = expected) with
            | Ok result -> (etag result.Version >=> json (stateJson id result.State result.Version)) next ctx
            | Error error -> commandError error next ctx

let openAccount (app: BankApp) : HttpHandler =
    withBody<OpenAccountRequest> (fun request ->
        match app.Accounts.Open request.Owner with
        | Ok accountId ->
            let id = AccountId.value accountId
            let state, version = app.Accounts.Load accountId

            setStatusCode 201
            >=> setHttpHeader "Location" $"/accounts/{id}"
            >=> etag version
            >=> json (stateJson id state version)
        | Error error -> commandError error)

let deposit app id =
    withBody<AmountRequest> (fun request -> runCommand app id (Deposit request.Amount))

let withdraw app id =
    withBody<AmountRequest> (fun request -> runCommand app id (Withdraw request.Amount))

let freeze app id =
    withBody<FreezeRequest> (fun request -> runCommand app id (Freeze(string request.Reason)))

let unfreeze app id = runCommand app id Unfreeze

let getAccount (app: BankApp) (id: string) : HttpHandler =
    fun next ctx ->
        match app.Balances.Current.TryFind id with
        | Some row ->
            (etag row.Version
             >=> json (accountJson row.AccountId row.Owner row.Balance row.Frozen row.Version))
                next
                ctx
        | None -> respondError 404 "account_not_found" (DomainError.describe AccountNotOpened) next ctx

let listAccounts (app: BankApp) : HttpHandler =
    fun next ctx ->
        let view = app.Balances.Current

        let accounts =
            view
            |> Seq.map (fun kv -> kv.Value)
            |> Seq.sortBy (fun row -> row.Owner, row.AccountId)
            |> Seq.map (fun row -> accountJson row.AccountId row.Owner row.Balance row.Frozen row.Version)
            |> Array.ofSeq

        json
            {| accounts = accounts
               total = Balances.total view |}
            next
            ctx

let getHistory (app: BankApp) (id: string) : HttpHandler =
    fun next ctx ->
        if app.Balances.Current.ContainsKey id then
            let entries =
                History.forAccount id app.History.Current
                |> List.map (fun e ->
                    {| position = e.Position
                       version = e.Version
                       timestamp = e.Timestamp
                       kind = e.Kind
                       amount = e.Amount
                       balanceAfter = e.BalanceAfter
                       counterparty = Option.toObj e.Counterparty |})

            json {| id = id; entries = entries |} next ctx
        else
            respondError 404 "account_not_found" (DomainError.describe AccountNotOpened) next ctx

let private transferJson (result: TransferResult) =
    let status, reason =
        match result.Outcome with
        | Completed -> "completed", null
        | Failed reason -> "failed", reason
        | Compensated reason -> "compensated", reason

    {| transferId = TransferId.value result.TransferId
       from = AccountId.value result.Info.Source
       ``to`` = AccountId.value result.Info.Target
       amount = result.Info.Amount
       status = status
       reason = reason |}

/// Hlavička Idempotency-Key umožní bezpečně opakovat požadavek:
/// převod se stejným klíčem se provede jen jednou.
let transfer (app: BankApp) : HttpHandler =
    withBody<TransferRequest> (fun request next ctx ->
        let transferId =
            match ctx.TryGetRequestHeader "Idempotency-Key" with
            | Some key when not (String.IsNullOrWhiteSpace key) -> TransferId(key.Trim())
            | _ -> TransferId.create ()

        let info =
            { Source = AccountId(string request.From)
              Target = AccountId(string request.To)
              Amount = request.Amount }

        match app.Transfers.Start(transferId, info) with
        | Error message -> respondError 400 "invalid_transfer" message next ctx
        | Ok result ->
            let status =
                match result.Outcome with
                | Completed -> 200
                | Failed _
                | Compensated _ -> 422

            (setStatusCode status >=> json (transferJson result)) next ctx)

let getTransfer (app: BankApp) (id: string) : HttpHandler =
    match app.Transfers.Status(TransferId id) with
    | Unknown -> respondError 404 "transfer_not_found" $"unknown transfer {id}"
    | Pending(info, step) ->
        setStatusCode 202
        >=> json
                {| transferId = id
                   from = AccountId.value info.Source
                   ``to`` = AccountId.value info.Target
                   amount = info.Amount
                   status = "pending"
                   step = (string step).ToLowerInvariant() |}
    | Done result -> json (transferJson result)

let webApp (app: BankApp) : HttpHandler =
    choose
        [ GET >=> route "/health" >=> text "ok"
          GET >=> route "/accounts" >=> listAccounts app
          POST >=> route "/accounts" >=> openAccount app
          GET >=> routef "/accounts/%s/history" (getHistory app)
          GET >=> routef "/accounts/%s" (getAccount app)
          POST >=> routef "/accounts/%s/deposits" (deposit app)
          POST >=> routef "/accounts/%s/withdrawals" (withdraw app)
          POST >=> routef "/accounts/%s/freeze" (freeze app)
          POST >=> routef "/accounts/%s/unfreeze" (unfreeze app)
          POST >=> route "/transfers" >=> transfer app
          GET >=> routef "/transfers/%s" (getTransfer app)
          RequestErrors.NOT_FOUND
              {| error = "not_found"
                 message = "no such endpoint" |} ]

let errorHandler (ex: Exception) (logger: Microsoft.Extensions.Logging.ILogger) : HttpHandler =
    Microsoft.Extensions.Logging.LoggerExtensions.LogError(logger, ex, "Unhandled exception")

    clearResponse
    >=> respondError 500 "internal_error" "an unexpected error occurred"
