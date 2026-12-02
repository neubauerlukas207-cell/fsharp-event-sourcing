/// Složení aplikace: event story, snapshoty, služba účtů, saga a projekce.
module Bank.BankApp

open System
open System.IO
open Bank.Domain
open Bank.EventStore
open Bank.Snapshots
open Bank.Transfer
open Bank.AccountService
open Bank.TransferSaga
open Bank.Projections

type BankApp =
    { Accounts: AccountService
      Transfers: TransferSaga
      Balances: ProjectionRunner<Balances.View>
      History: ProjectionRunner<History.View>
      AccountEvents: IEventStore<AccountEvent>
      Close: unit -> unit }

    interface IDisposable with
        member this.Dispose() = this.Close()

let defaultSnapshotEvery = 20

let create
    (accountEvents: IEventStore<AccountEvent>)
    (transferEvents: IEventStore<TransferEvent>)
    (snapshots: ISnapshotStore<AccountState>)
    (close: unit -> unit)
    =
    let accounts = AccountService(accountEvents, snapshots, defaultSnapshotEvery)

    let execute accountId command =
        accounts.Execute(accountId, command) |> Result.map ignore

    { Accounts = accounts
      Transfers = TransferSaga(transferEvents, execute)
      Balances = ProjectionRunner(accountEvents, Balances.empty, Balances.apply)
      History = ProjectionRunner(accountEvents, History.empty, History.apply)
      AccountEvents = accountEvents
      Close = close }

let inMemory () =
    create (InMemoryEventStore()) (InMemoryEventStore()) (InMemorySnapshotStore()) ignore

/// Data v adresáři: accounts.jsonl, transfers.jsonl a snapshots/.
let fileBased (dataDir: string) =
    Directory.CreateDirectory dataDir |> ignore

    let accountEvents =
        new FileEventStore.FileEventStore<AccountEvent>(
            Path.Combine(dataDir, "accounts.jsonl"),
            Serialization.accountCodec
        )

    let transferEvents =
        new FileEventStore.FileEventStore<TransferEvent>(
            Path.Combine(dataDir, "transfers.jsonl"),
            Serialization.transferCodec
        )

    let snapshots =
        FileSnapshotStore(
            Path.Combine(dataDir, "snapshots"),
            Serialization.encodeAccountState,
            Serialization.decodeAccountState
        )

    let close () =
        (accountEvents :> IDisposable).Dispose()
        (transferEvents :> IDisposable).Dispose()

    let app = create accountEvents transferEvents snapshots close
    // Převody přerušené pádem se dokončí hned při startu.
    app.Transfers.ResumePending() |> ignore
    app
