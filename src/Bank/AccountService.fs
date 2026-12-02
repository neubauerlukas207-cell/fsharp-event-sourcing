/// Aplikační vrstva pro příkazy nad účty: načtení agregátu (snapshot +
/// zbylé události), rozhodnutí a zápis s optimistickou konkurencí.
module Bank.AccountService

open System
open System.Threading
open Bank.Domain
open Bank.EventStore
open Bank.Snapshots

type CommandError =
    | Rejected of DomainError
    | ConcurrencyConflict of expected: int64 * actual: int64

module CommandError =
    let describe (error: CommandError) =
        match error with
        | Rejected e -> DomainError.describe e
        | ConcurrencyConflict(expected, actual) ->
            $"concurrency conflict: expected version {expected}, but the account is at version {actual}"

type CommandResult =
    { Events: AccountEvent list
      State: AccountState
      Version: int64 }

let streamPrefix = "account-"

let streamId (AccountId id) = streamPrefix + id

let tryAccountId (stream: string) =
    if stream.StartsWith streamPrefix then
        Some(AccountId(stream.Substring streamPrefix.Length))
    else
        None

type AccountService(store: IEventStore<AccountEvent>, snapshots: ISnapshotStore<AccountState>, snapshotEvery: int) =
    let maxAttempts = 50

    /// Aktuální stav a verze účtu.
    member _.Load(accountId: AccountId) : AccountState * int64 =
        let stream = streamId accountId

        let state0, version0 =
            match snapshots.TryLoad stream with
            | Some snapshot -> snapshot.State, snapshot.Version
            | None -> Account.initial, 0L

        let events = store.ReadStream(stream, version0 + 1L)
        let state = events |> List.fold (fun s e -> Account.evolve s e.Event) state0

        let version =
            match List.tryLast events with
            | Some e -> e.Version
            | None -> version0

        state, version

    /// Provede příkaz. Bez `expectedVersion` se při souběžném zápisu příkaz
    /// zopakuje nad novým stavem; s ní vrátí konflikt (např. HTTP If-Match).
    member this.Execute(accountId: AccountId, command: AccountCommand, ?expectedVersion: int64) =
        let stream = streamId accountId

        let rec attempt n =
            let state, version = this.Load accountId

            match expectedVersion with
            | Some expected when expected <> version -> Error(ConcurrencyConflict(expected, version))
            | _ ->
                match Account.decide command state with
                | Error e -> Error(Rejected e)
                | Ok [] ->
                    Ok
                        { Events = []
                          State = state
                          Version = version }
                | Ok events ->
                    match store.Append(stream, Exactly version, events) with
                    | Ok newVersion ->
                        let newState = List.fold Account.evolve state events

                        if
                            snapshotEvery > 0
                            && newVersion / int64 snapshotEvery > version / int64 snapshotEvery
                        then
                            snapshots.Save(
                                stream,
                                { Version = newVersion
                                  State = newState }
                            )

                        Ok
                            { Events = events
                              State = newState
                              Version = newVersion }
                    | Error(WrongExpectedVersion(_, _, actual)) ->
                        if expectedVersion.IsNone && n < maxAttempts then
                            // Náhodné čekání rozbije "lockstep" souběžných pokusů.
                            Thread.Sleep(Random.Shared.Next(0, min n 10))
                            attempt (n + 1)
                        else
                            Error(ConcurrencyConflict(version, actual))

        attempt 1

    /// Otevře nový účet s vygenerovaným identifikátorem.
    member this.Open(owner: string) : Result<AccountId, CommandError> =
        let id = AccountId.create ()
        this.Execute(id, OpenAccount owner) |> Result.map (fun _ -> id)
