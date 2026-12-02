module Bank.Tests.ProjectionTests

open Expecto
open Bank.Domain
open Bank.Transfer
open Bank.Projections
open Bank.BankApp

let private openWith (app: BankApp) owner amount =
    let id = app.Accounts.Open owner |> Result.defaultWith (failtestf "%A")
    app.Accounts.Execute(id, Deposit amount) |> ignore
    id

[<Tests>]
let tests =
    testList
        "Projections"
        [ testCase "balances follow deposits, withdrawals, transfers and freezing"
          <| fun () ->
              use app = inMemory ()
              let alice = openWith app "Alice" 100m
              let bob = openWith app "Bob" 50m
              app.Accounts.Execute(alice, Withdraw 10m) |> ignore

              app.Transfers.Start(
                  TransferId "t1",
                  { Source = alice
                    Target = bob
                    Amount = 25m }
              )
              |> ignore

              app.Accounts.Execute(bob, Freeze "check") |> ignore
              let view = app.Balances.Current
              let row id = view[AccountId.value id]
              Expect.equal (row alice).Balance 65m "alice"
              Expect.equal (row bob).Balance 75m "bob"
              Expect.isTrue (row bob).Frozen "bob is frozen"
              Expect.equal (row bob).Version 4L "version of the last event"
              Expect.equal (Balances.total view) 140m "total"

          testCase "history lists every event with the running balance"
          <| fun () ->
              use app = inMemory ()
              let alice = openWith app "Alice" 100m
              let bob = openWith app "Bob" 0.01m
              app.Accounts.Execute(alice, Withdraw 30m) |> ignore

              app.Transfers.Start(
                  TransferId "t1",
                  { Source = alice
                    Target = bob
                    Amount = 20m }
              )
              |> ignore

              let history = History.forAccount (AccountId.value alice) app.History.Current

              Expect.equal
                  (history |> List.map (fun e -> e.Kind, e.Amount, e.BalanceAfter))
                  [ "opened", 0m, 0m
                    "deposit", 100m, 100m
                    "withdrawal", 30m, 70m
                    "transfer_out", 20m, 50m ]
                  "entries"

              Expect.equal (List.last history).Counterparty (Some(AccountId.value bob)) "counterparty"

          testCase "an incrementally updated projection equals a full rebuild"
          <| fun () ->
              use app = inMemory ()
              let alice = openWith app "Alice" 100m
              let _ = app.Balances.Current // projekce dožene první události
              let bob = openWith app "Bob" 10m
              app.Accounts.Execute(alice, Deposit 5m) |> ignore
              app.Accounts.Execute(bob, Withdraw 3m) |> ignore
              let incremental = app.Balances.Current
              let rebuilt = rebuild app.AccountEvents Balances.empty Balances.apply
              Expect.equal incremental rebuilt "same view"
              Expect.equal app.Balances.Position 6L "position of the last event" ]
