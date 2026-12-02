/// Saga převodu: odepsat ze zdroje → připsat na cíl → hotovo.
/// Když připsání selže (cílový účet je zmrazený nebo neexistuje),
/// saga peníze vrátí zdroji (kompenzace).
module Bank.TransferSaga

open Bank.Domain
open Bank.EventStore
open Bank.Transfer
open Bank.AccountService

type TransferResult =
    { TransferId: TransferId
      Info: TransferInfo
      Outcome: Outcome }

type TransferStatus =
    | Unknown
    | Pending of TransferInfo * Step
    | Done of TransferResult

/// Provedení příkazu nad účtem (v produkci AccountService, v testech
/// se dá obalit a simulovat pád).
type Executor = AccountId -> AccountCommand -> Result<unit, CommandError>

let streamPrefix = "transfer-"

let streamId (TransferId id) = streamPrefix + id

exception CompensationFailed of transferId: TransferId * reason: string

type TransferSaga(store: IEventStore<TransferEvent>, execute: Executor) =
    let load transferId =
        let events = store.ReadStream(streamId transferId, 1L)
        Transfer.fold (events |> List.map (fun e -> e.Event)), int64 events.Length

    /// Konflikt verzí znamená, že sagu mezitím posunul někdo jiný;
    /// smyčka si stav prostě načte znovu.
    let record transferId version event =
        store.Append(streamId transferId, Exactly version, [ event ]) |> ignore

    /// Posouvá sagu, dokud neskončí. Bezpečné volat opakovaně i po pádu:
    /// příkazy nad účty jsou idempotentní podle TransferId.
    member _.Run(transferId: TransferId) : TransferResult option =
        let rec loop steps =
            if steps > 10 then
                failwith $"transfer {TransferId.value transferId} did not finish"

            let state, version = load transferId

            match state with
            | NotStarted -> None
            | Finished(info, outcome) ->
                Some
                    { TransferId = transferId
                      Info = info
                      Outcome = outcome }
            | InProgress(info, Started) ->
                let event =
                    match execute info.Source (DebitForTransfer(transferId, info.Target, info.Amount)) with
                    | Ok() -> SourceDebited
                    | Error err -> TransferFailed(CommandError.describe err)

                record transferId version event
                loop (steps + 1)
            | InProgress(info, Debited) ->
                let event =
                    match execute info.Target (CreditFromTransfer(transferId, info.Source, info.Amount)) with
                    | Ok() -> TargetCredited
                    | Error err ->
                        match execute info.Source (RefundTransfer transferId) with
                        | Ok() -> TransferCompensated(CommandError.describe err)
                        | Error refundError -> raise (CompensationFailed(transferId, CommandError.describe refundError))

                record transferId version event
                loop (steps + 1)
            | InProgress(_, Credited) ->
                record transferId version TransferCompleted
                loop (steps + 1)

        loop 0

    /// Založí převod a provede ho. Opakované volání se stejným Id převod
    /// neprovede dvakrát, jen vrátí jeho výsledek.
    member this.Start(transferId: TransferId, info: TransferInfo) : Result<TransferResult, string> =
        if info.Source = info.Target then
            Error "source and target accounts must differ"
        else
            store.Append(streamId transferId, NoStream, [ TransferStarted info ]) |> ignore

            match this.Run transferId with
            | Some result -> Ok result
            | None -> Error "the transfer was not recorded"

    member _.Status(transferId: TransferId) : TransferStatus =
        match fst (load transferId) with
        | NotStarted -> Unknown
        | InProgress(info, step) -> Pending(info, step)
        | Finished(info, outcome) ->
            Done
                { TransferId = transferId
                  Info = info
                  Outcome = outcome }

    /// Dokončí převody přerušené pádem (volá se při startu aplikace).
    member this.ResumePending() : TransferResult list =
        store.ReadAll 1L
        |> List.map (fun e -> e.StreamId)
        |> List.distinct
        |> List.filter (fun s -> s.StartsWith streamPrefix)
        |> List.map (fun s -> TransferId(s.Substring streamPrefix.Length))
        |> List.filter (fun id ->
            match this.Status id with
            | Pending _ -> true
            | _ -> false)
        |> List.choose this.Run
