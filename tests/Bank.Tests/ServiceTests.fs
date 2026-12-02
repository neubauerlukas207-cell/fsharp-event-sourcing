module Bank.Tests.ServiceTests

open System.Threading.Tasks
open Expecto
open Bank.Domain
open Bank.EventStore
open Bank.Snapshots
open Bank.AccountService

let private service snapshotEvery =
    let store = InMemoryEventStore<AccountEvent>() :> IEventStore<_>
    let snapshots = InMemorySnapshotStore<AccountState>()
    store, snapshots, AccountService(store, snapshots, snapshotEvery)

let private balanceOf (svc: AccountService) id = fst (svc.Load id) |> Account.balance

[<Tests>]
let tests =
    testList
        "Account service"
        [ testCase "executes commands and returns the new state and version"
          <| fun () ->
              let _, _, svc = service 0
              let id = svc.Open "Alice" |> Result.defaultWith (failtestf "%A")

              match svc.Execute(id, Deposit 40m) with
              | Ok result ->
                  Expect.equal result.Events [ MoneyDeposited 40m ] "events"
                  Expect.equal result.Version 2L "version"
                  Expect.equal (Account.balance result.State) 40m "balance"
              | Error e -> failtestf "unexpected %A" e

          testCase "business rule violations are returned, nothing is stored"
          <| fun () ->
              let store, _, svc = service 0
              let id = svc.Open "Alice" |> Result.defaultWith (failtestf "%A")
              Expect.equal (svc.Execute(id, Withdraw 1m)) (Error(Rejected(InsufficientFunds(0m, 1m)))) "rejected"
              Expect.equal (store.ReadStream(streamId id, 1L)).Length 1 "only the opening event"

          testCase "an explicit expected version detects a concurrent change"
          <| fun () ->
              let _, _, svc = service 0
              let id = svc.Open "Alice" |> Result.defaultWith (failtestf "%A")
              svc.Execute(id, Deposit 10m) |> ignore
              // Klient viděl verzi 1, mezitím proběhl vklad.
              Expect.equal
                  (svc.Execute(id, Withdraw 5m, expectedVersion = 1L))
                  (Error(ConcurrencyConflict(1L, 2L)))
                  "conflict"

              Expect.isOk (svc.Execute(id, Withdraw 5m, expectedVersion = 2L)) "matching version"

          testCase "parallel deposits without an expected version are retried, none is lost"
          <| fun () ->
              let _, _, svc = service 0
              let id = svc.Open "Alice" |> Result.defaultWith (failtestf "%A")

              let results =
                  Array.init 4 (fun _ -> Task.Run(fun () -> [ for _ in 1..50 -> svc.Execute(id, Deposit 1m) ]))
                  |> Task.WhenAll
                  |> fun t -> t.Result |> List.concat

              Expect.all results Result.isOk "every deposit succeeded"
              let state, version = svc.Load id
              Expect.equal (Account.balance state) 200m "balance"
              Expect.equal version 201L "version"

          testCase "snapshots are taken periodically and used for loading"
          <| fun () ->
              let store, snapshots, svc = service 10
              let id = svc.Open "Alice" |> Result.defaultWith (failtestf "%A")

              for _ in 1..24 do
                  svc.Execute(id, Deposit 1m) |> ignore

              let snapshot = (snapshots :> ISnapshotStore<_>).TryLoad(streamId id)
              Expect.equal (snapshot |> Option.map (fun s -> s.Version)) (Some 20L) "latest snapshot"

              let fromEvents =
                  store.ReadStream(streamId id, 1L) |> List.map (fun e -> e.Event) |> Account.fold

              Expect.equal (svc.Load id) (fromEvents, 25L) "snapshot + tail = full replay"

              // Podvržený snapshot dokazuje, že se při načítání opravdu používá.
              (snapshots :> ISnapshotStore<_>)
                  .Save(
                      streamId id,
                      { Version = 25L
                        State = Account.initial }
                  )

              Expect.equal (fst (svc.Load id)) NotOpened "loaded from the snapshot"

          testCase "balance is read through the aggregate"
          <| fun () ->
              let _, _, svc = service 3
              let id = svc.Open "Bob" |> Result.defaultWith (failtestf "%A")

              for amount in [ 10m; 20m; 30m ] do
                  svc.Execute(id, Deposit amount) |> ignore

              svc.Execute(id, Withdraw 15m) |> ignore
              Expect.equal (balanceOf svc id) 45m "balance" ]
