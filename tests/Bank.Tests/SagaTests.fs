module Bank.Tests.SagaTests

open Expecto
open Bank.Domain
open Bank.EventStore
open Bank.Snapshots
open Bank.Transfer
open Bank.AccountService
open Bank.TransferSaga

type private Fixture =
    { Accounts: AccountService
      AccountEvents: IEventStore<AccountEvent>
      TransferEvents: IEventStore<TransferEvent> }

    member f.Saga(execute: Executor) = TransferSaga(f.TransferEvents, execute)

    member f.Saga() =
        f.Saga(fun id command -> f.Accounts.Execute(id, command) |> Result.map ignore)

    member f.Balance(id) =
        fst (f.Accounts.Load id) |> Account.balance

    member f.AccountHistory(id) =
        f.AccountEvents.ReadStream(Bank.AccountService.streamId id, 1L)
        |> List.map (fun e -> e.Event)

    member f.SagaHistory(id) =
        f.TransferEvents.ReadStream(Bank.TransferSaga.streamId id, 1L)
        |> List.map (fun e -> e.Event)

let private setup () =
    let accountEvents = InMemoryEventStore<AccountEvent>()

    let fixture =
        { Accounts = AccountService(accountEvents, InMemorySnapshotStore(), 0)
          AccountEvents = accountEvents
          TransferEvents = InMemoryEventStore<TransferEvent>() }

    let openWith owner amount =
        let id = fixture.Accounts.Open owner |> Result.defaultWith (failtestf "%A")

        if amount > 0m then
            fixture.Accounts.Execute(id, Deposit amount) |> ignore

        id

    let alice = openWith "Alice" 100m
    let bob = openWith "Bob" 10m
    fixture, alice, bob

let private info source target amount =
    { Source = source
      Target = target
      Amount = amount }

let private outcomeOf result =
    match result with
    | Ok r -> r.Outcome
    | Error e -> failtestf "transfer was not started: %s" e

[<Tests>]
let tests =
    testList
        "Transfer saga"
        [ testCase "successful transfer moves the money and records every step"
          <| fun () ->
              let f, alice, bob = setup ()
              let tid = TransferId "t1"
              let outcome = f.Saga().Start(tid, info alice bob 30m) |> outcomeOf
              Expect.equal outcome Completed "outcome"
              Expect.equal (f.Balance alice) 70m "source"
              Expect.equal (f.Balance bob) 40m "target"

              Expect.equal
                  (f.SagaHistory tid)
                  [ TransferStarted(info alice bob 30m)
                    SourceDebited
                    TargetCredited
                    TransferCompleted ]
                  "saga stream"

              Expect.contains (f.AccountHistory alice) (TransferDebited(tid, bob, 30m)) "debit event"
              Expect.contains (f.AccountHistory bob) (TransferCredited(tid, alice, 30m)) "credit event"

          testCase "insufficient funds: the transfer fails and nothing changes"
          <| fun () ->
              let f, alice, bob = setup ()
              let tid = TransferId "t1"
              let outcome = f.Saga().Start(tid, info alice bob 500m) |> outcomeOf

              Expect.equal outcome (Failed "insufficient funds: balance 100, requested 500") "outcome"
              Expect.equal (f.Balance alice, f.Balance bob) (100m, 10m) "balances"
              Expect.equal (f.SagaHistory tid).Length 2 "started + failed"

          testCase "frozen target: the debit is compensated by a refund"
          <| fun () ->
              let f, alice, bob = setup ()
              f.Accounts.Execute(bob, Freeze "court order") |> ignore
              let tid = TransferId "t1"
              let outcome = f.Saga().Start(tid, info alice bob 30m) |> outcomeOf

              Expect.equal outcome (Compensated "the account is frozen") "outcome"
              Expect.equal (f.Balance alice, f.Balance bob) (100m, 10m) "balances restored"

              Expect.equal
                  (f.AccountHistory alice |> List.skip 2)
                  [ TransferDebited(tid, bob, 30m); TransferRefunded(tid, 30m) ]
                  "debit followed by the compensating refund"

              Expect.equal
                  (f.SagaHistory tid)
                  [ TransferStarted(info alice bob 30m)
                    SourceDebited
                    TransferCompensated "the account is frozen" ]
                  "saga stream"

          testCase "missing target account is compensated as well"
          <| fun () ->
              let f, alice, _ = setup ()

              let outcome =
                  f.Saga().Start(TransferId "t1", info alice (AccountId "nobody") 30m)
                  |> outcomeOf

              Expect.equal outcome (Compensated "the account does not exist") "outcome"
              Expect.equal (f.Balance alice) 100m "money is back"

          testCase "transfer to the same account is rejected before it starts"
          <| fun () ->
              let f, alice, _ = setup ()
              Expect.isError (f.Saga().Start(TransferId "t1", info alice alice 1m)) "rejected"
              Expect.isEmpty (f.SagaHistory(TransferId "t1")) "nothing recorded"

          testCase "starting the same transfer twice moves the money once"
          <| fun () ->
              let f, alice, bob = setup ()
              let saga = f.Saga()
              let tid = TransferId "t1"
              saga.Start(tid, info alice bob 30m) |> ignore
              let second = saga.Start(tid, info alice bob 30m) |> outcomeOf
              Expect.equal second Completed "same result"
              Expect.equal (f.Balance alice, f.Balance bob) (70m, 40m) "moved once"

          testCase "crash after the debit: resuming finishes the transfer exactly once"
          <| fun () ->
              let f, alice, bob = setup ()
              let tid = TransferId "t1"
              let normal = fun id command -> f.Accounts.Execute(id, command) |> Result.map ignore

              // Proces spadne hned po odepsání, dřív než saga zapíše SourceDebited.
              let crashing =
                  fun id command ->
                      let result = normal id command

                      match command with
                      | DebitForTransfer _ -> failwith "simulated crash"
                      | _ -> result

              Expect.throws (fun () -> f.Saga(crashing).Start(tid, info alice bob 30m) |> ignore) "crash"
              Expect.equal (f.Balance alice, f.Balance bob) (70m, 10m) "money is in flight"
              Expect.equal (f.Saga().Status tid) (Pending(info alice bob 30m, Started)) "saga is pending"

              let resumed = f.Saga().ResumePending()
              Expect.equal (resumed |> List.map (fun r -> r.Outcome)) [ Completed ] "resumed"
              Expect.equal (f.Balance alice, f.Balance bob) (70m, 40m) "debited once, credited once"

          testCase "crash after the credit: resuming does not credit twice"
          <| fun () ->
              let f, alice, bob = setup ()
              let tid = TransferId "t1"
              let normal = fun id command -> f.Accounts.Execute(id, command) |> Result.map ignore

              let crashing =
                  fun id command ->
                      let result = normal id command

                      match command with
                      | CreditFromTransfer _ -> failwith "simulated crash"
                      | _ -> result

              Expect.throws (fun () -> f.Saga(crashing).Start(tid, info alice bob 30m) |> ignore) "crash"
              f.Saga().ResumePending() |> ignore
              Expect.equal (f.Balance alice, f.Balance bob) (70m, 40m) "balances"

              Expect.equal
                  (f.AccountHistory bob
                   |> List.filter (fun e ->
                       match e with
                       | TransferCredited _ -> true
                       | _ -> false))
                      .Length
                  1
                  "a single credit event" ]
