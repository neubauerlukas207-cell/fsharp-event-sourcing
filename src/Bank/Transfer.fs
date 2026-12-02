/// Události a stav procesu převodu mezi účty (saga / process manager).
///
/// Převod se týká dvou agregátů, takže ho nejde provést jednou transakcí.
/// Saga si proto vede vlastní stream událostí a po každém kroku zapíše,
/// kam došla. Po pádu ji jde ze streamu obnovit a dokončit.
module Bank.Transfer

open Bank.Domain

type TransferInfo =
    { Source: AccountId
      Target: AccountId
      Amount: decimal }

type TransferEvent =
    | TransferStarted of TransferInfo
    | SourceDebited
    | TargetCredited
    | TransferCompleted
    /// Odepsání ze zdrojového účtu selhalo – není co kompenzovat.
    | TransferFailed of reason: string
    /// Připsání selhalo – peníze se vrátily na zdrojový účet.
    | TransferCompensated of reason: string

type Step =
    | Started
    | Debited
    | Credited

type Outcome =
    | Completed
    | Failed of reason: string
    | Compensated of reason: string

type TransferState =
    | NotStarted
    | InProgress of TransferInfo * Step
    | Finished of TransferInfo * Outcome

let evolve (state: TransferState) (event: TransferEvent) : TransferState =
    match state, event with
    | NotStarted, TransferStarted info -> InProgress(info, Started)
    | InProgress(info, Started), SourceDebited -> InProgress(info, Debited)
    | InProgress(info, Debited), TargetCredited -> InProgress(info, Credited)
    | InProgress(info, Credited), TransferCompleted -> Finished(info, Completed)
    | InProgress(info, Started), TransferFailed reason -> Finished(info, Failed reason)
    | InProgress(info, Debited), TransferCompensated reason -> Finished(info, Compensated reason)
    | _ -> state

let fold (events: TransferEvent seq) = Seq.fold evolve NotStarted events
