/// Čtecí modely (CQRS): odvozené z proudu všech událostí účtů.
module Bank.Projections

open System
open Bank.Domain
open Bank.EventStore

type AccountSummary =
    { AccountId: string
      Owner: string
      Balance: decimal
      Frozen: bool
      Version: int64 }

type HistoryEntry =
    { Position: int64
      Version: int64
      Timestamp: DateTimeOffset
      Kind: string
      Amount: decimal
      BalanceAfter: decimal
      Counterparty: string option }

/// O kolik událost změní zůstatek.
let balanceDelta (event: AccountEvent) =
    match event with
    | MoneyDeposited amount
    | TransferCredited(_, _, amount)
    | TransferRefunded(_, amount) -> amount
    | MoneyWithdrawn amount
    | TransferDebited(_, _, amount) -> -amount
    | AccountOpened _
    | AccountFrozen _
    | AccountUnfrozen -> 0m

module Balances =
    type View = Map<string, AccountSummary>

    let empty: View = Map.empty

    let apply (view: View) (recorded: RecordedEvent<AccountEvent>) : View =
        match AccountService.tryAccountId recorded.StreamId with
        | None -> view
        | Some(AccountId id) ->
            match recorded.Event, view.TryFind id with
            | AccountOpened owner, _ ->
                view.Add(
                    id,
                    { AccountId = id
                      Owner = owner
                      Balance = 0m
                      Frozen = false
                      Version = recorded.Version }
                )
            | _, None -> view
            | event, Some row ->
                let frozen =
                    match event with
                    | AccountFrozen _ -> true
                    | AccountUnfrozen -> false
                    | _ -> row.Frozen

                view.Add(
                    id,
                    { row with
                        Balance = row.Balance + balanceDelta event
                        Frozen = frozen
                        Version = recorded.Version }
                )

    let total (view: View) =
        view |> Seq.sumBy (fun kv -> kv.Value.Balance)

module History =
    /// Pro každý účet záznamy od nejnovějšího.
    type View = Map<string, HistoryEntry list>

    let empty: View = Map.empty

    let private describe (event: AccountEvent) =
        match event with
        | AccountOpened _ -> "opened", 0m, None
        | MoneyDeposited amount -> "deposit", amount, None
        | MoneyWithdrawn amount -> "withdrawal", amount, None
        | TransferDebited(_, AccountId target, amount) -> "transfer_out", amount, Some target
        | TransferCredited(_, AccountId source, amount) -> "transfer_in", amount, Some source
        | TransferRefunded(TransferId transferId, amount) -> "transfer_refund", amount, Some transferId
        | AccountFrozen reason -> "frozen", 0m, Some reason
        | AccountUnfrozen -> "unfrozen", 0m, None

    let apply (view: View) (recorded: RecordedEvent<AccountEvent>) : View =
        match AccountService.tryAccountId recorded.StreamId with
        | None -> view
        | Some(AccountId id) ->
            let entries = view.TryFind id |> Option.defaultValue []

            let previousBalance =
                match entries with
                | last :: _ -> last.BalanceAfter
                | [] -> 0m

            let kind, amount, counterparty = describe recorded.Event

            let entry =
                { Position = recorded.Position
                  Version = recorded.Version
                  Timestamp = recorded.Timestamp
                  Kind = kind
                  Amount = amount
                  BalanceAfter = previousBalance + balanceDelta recorded.Event
                  Counterparty = counterparty }

            view.Add(id, entry :: entries)

    let forAccount (id: string) (view: View) =
        view.TryFind id |> Option.defaultValue [] |> List.rev

/// Přestaví projekci od začátku.
let rebuild (store: IEventStore<AccountEvent>) (initial: 'v) (apply: 'v -> RecordedEvent<AccountEvent> -> 'v) =
    store.ReadAll 1L |> List.fold apply initial

/// Drží projekci a při čtení ji dožene o nové události (čtení po zápisu
/// tak vždy vidí vlastní změny).
type ProjectionRunner<'v>(store: IEventStore<AccountEvent>, initial: 'v, apply: 'v -> RecordedEvent<AccountEvent> -> 'v)
    =
    let gate = obj ()
    let mutable view = initial
    let mutable position = 0L

    member _.Current: 'v =
        lock gate (fun () ->
            let events = store.ReadAll(position + 1L)
            view <- List.fold apply view events

            match List.tryLast events with
            | Some e -> position <- e.Position
            | None -> ()

            view)

    member _.Position = lock gate (fun () -> position)
