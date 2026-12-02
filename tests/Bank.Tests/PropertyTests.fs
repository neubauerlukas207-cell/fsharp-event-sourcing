module Bank.Tests.PropertyTests

open System
open System.Text.Json.Nodes
open Expecto
open FsCheck
open FsCheck.FSharp
open Bank.Domain
open Bank.EventStore
open Bank.FileEventStore
open Bank.Snapshots
open Bank.Serialization
open Bank.Transfer
open Bank.AccountService
open Bank.Projections
open Bank.Tests.Generators

let private config =
    { FsCheckConfig.defaultConfig with
        maxTest = 200 }

/// Zakóduje do textu a zpátky, jako by šlo přes disk.
let private throughText (eventType: string, data: JsonObject) =
    eventType, JsonNode.Parse(data.ToJsonString()).AsObject()

// Převod mezi účty ve scénáři: indexy účtů a částka.
type private Op =
    | TransferOp of source: int * target: int * amount: decimal
    | FreezeOp of int
    | UnfreezeOp of int

let private scenario =
    gen {
        let! count = Gen.choose (2, 4)
        let! initial = Gen.listOfLength count amount
        let index = Gen.choose (0, count - 1)

        let op =
            Gen.frequency
                [ 8, Gen.map3 (fun s t a -> TransferOp(s, t, a)) index index anyAmount
                  1, index |> Gen.map FreezeOp
                  1, index |> Gen.map UnfreezeOp ]

        let! ops = Gen.listOf op
        return initial, ops
    }

/// Model: co by se stalo, kdyby se příkazy aplikovaly přímo na agregát.
let private model (commands: AccountCommand list) =
    commands
    |> List.fold
        (fun state command ->
            match Account.decide command state with
            | Ok events -> List.fold Account.evolve state events
            | Error _ -> state)
        Account.initial

[<Tests>]
let tests =
    testList
        "Properties"
        [ testPropertyWithConfig config "account events survive JSON encoding"
          <| Prop.forAll (Arb.fromGen accountEvent) (fun event ->
              let eventType, data = encodeAccountEvent event |> throughText
              decodeAccountEvent eventType data = Ok event)

          testPropertyWithConfig config "transfer events survive JSON encoding"
          <| Prop.forAll (Arb.fromGen transferEvent) (fun event ->
              let eventType, data = encodeTransferEvent event |> throughText
              decodeTransferEvent eventType data = Ok event)

          testPropertyWithConfig config "a commit line decodes to the same recorded events"
          <| Prop.forAll (Arb.fromGen (Gen.nonEmptyListOf accountEvent)) (fun events ->
              let timestamp = DateTimeOffset(2026, 3, 4, 5, 6, 7, 891, TimeSpan.FromHours 2.0)

              let recorded =
                  events
                  |> List.mapi (fun i e ->
                      { StreamId = "account-x"
                        Version = int64 i + 4L
                        Position = int64 i + 10L
                        Timestamp = timestamp
                        Event = e })

              let line = encodeCommit accountCodec recorded
              not (line.Contains '\n') && decodeCommit accountCodec line = Ok recorded)

          testPropertyWithConfig config "account snapshots survive JSON encoding"
          <| Prop.forAll (Arb.fromGen (Gen.listOf accountEvent)) (fun events ->
              let state = Account.fold events
              let text = (encodeAccountState state).ToJsonString()
              decodeAccountState (JsonNode.Parse(text).AsObject()) = Ok state)

          testPropertyWithConfig config "replay gives the same state (with snapshots, without, after reopening)"
          <| Prop.forAll (Arb.fromGen (Gen.listOf accountCommand)) (fun commands ->
              let commands = OpenAccount "Alice" :: commands
              let expected = model commands
              use dir = new TempDir()
              let path = dir.File "accounts.jsonl"
              let id = AccountId "x"

              let live =
                  use store = new FileEventStore<AccountEvent>(path, accountCodec)
                  let service = AccountService(store, InMemorySnapshotStore(), 3)

                  for command in commands do
                      service.Execute(id, command) |> ignore

                  fst (service.Load id)

              use reopened = new FileEventStore<AccountEvent>(path, accountCodec)
              let store = reopened :> IEventStore<_>

              let replayed =
                  store.ReadStream(streamId id, 1L) |> List.map (fun e -> e.Event) |> Account.fold

              let withoutSnapshots =
                  AccountService(store, InMemorySnapshotStore(), 0).Load id |> fst

              live = expected
              && replayed = expected
              && withoutSnapshots = expected
              && Account.balance expected >= 0m)

          testPropertyWithConfig config "transfers never create or destroy money"
          <| Prop.forAll (Arb.fromGen scenario) (fun (initial, ops) ->
              use app = Bank.BankApp.inMemory ()

              let ids =
                  initial
                  |> List.mapi (fun i amount ->
                      let id = app.Accounts.Open $"owner{i}" |> Result.defaultWith (failtestf "%A")
                      app.Accounts.Execute(id, Deposit amount) |> ignore
                      id)
                  |> Array.ofList

              let total = List.sum initial

              let balances () =
                  ids |> Array.map (fun id -> fst (app.Accounts.Load id) |> Account.balance)

              let invariantHolds () =
                  let current = balances ()
                  Array.sum current = total && Array.forall (fun b -> b >= 0m) current

              let allSteps =
                  ops
                  |> List.mapi (fun n op ->
                      match op with
                      | TransferOp(s, t, a) ->
                          app.Transfers.Start(
                              TransferId $"t{n}",
                              { Source = ids[s]
                                Target = ids[t]
                                Amount = a }
                          )
                          |> ignore
                      | FreezeOp i -> app.Accounts.Execute(ids[i], Freeze "test") |> ignore
                      | UnfreezeOp i -> app.Accounts.Execute(ids[i], Unfreeze) |> ignore

                      invariantHolds ())
                  |> List.forall id

              let projection = app.Balances.Current

              let projectionAgrees =
                  ids
                  |> Array.forall (fun id ->
                      projection[AccountId.value id].Balance = (fst (app.Accounts.Load id) |> Account.balance))

              (allSteps && Balances.total projection = total && projectionAgrees)
              |> Prop.label $"{List.length ops} operations on {initial.Length} accounts") ]
