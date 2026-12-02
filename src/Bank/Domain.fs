/// Agregát bankovního účtu: příkazy, události, stav a business pravidla.
///
/// Agregát je čistá funkce: `decide` z příkazu a stavu vyrobí události
/// (nebo chybu), `evolve` z události a stavu vyrobí nový stav. Stav účtu
/// je tedy vždy jen `List.fold evolve initial events`.
module Bank.Domain

open System

type AccountId = AccountId of string

module AccountId =
    let value (AccountId id) = id

    let create () =
        AccountId(Guid.NewGuid().ToString("N").Substring(0, 12))

type TransferId = TransferId of string

module TransferId =
    let value (TransferId id) = id

    let create () =
        TransferId(Guid.NewGuid().ToString("N").Substring(0, 12))

type AccountEvent =
    | AccountOpened of owner: string
    | MoneyDeposited of amount: decimal
    | MoneyWithdrawn of amount: decimal
    | TransferDebited of transferId: TransferId * target: AccountId * amount: decimal
    | TransferCredited of transferId: TransferId * source: AccountId * amount: decimal
    | TransferRefunded of transferId: TransferId * amount: decimal
    | AccountFrozen of reason: string
    | AccountUnfrozen

type AccountCommand =
    | OpenAccount of owner: string
    | Deposit of amount: decimal
    | Withdraw of amount: decimal
    | DebitForTransfer of transferId: TransferId * target: AccountId * amount: decimal
    | CreditFromTransfer of transferId: TransferId * source: AccountId * amount: decimal
    | RefundTransfer of transferId: TransferId
    | Freeze of reason: string
    | Unfreeze

type Account =
    {
        Owner: string
        Balance: decimal
        Frozen: bool
        /// Všechny odchozí převody (kvůli kompenzaci a idempotenci).
        Debits: Map<TransferId, decimal>
        Refunded: Set<TransferId>
        Credited: Set<TransferId>
    }

type AccountState =
    | NotOpened
    | Opened of Account

type DomainError =
    | AccountAlreadyOpened
    | AccountNotOpened
    | AccountIsFrozen
    | AccountAlreadyFrozen
    | AccountNotFrozen
    | InvalidOwner
    | InvalidAmount of amount: decimal
    | InsufficientFunds of balance: decimal * requested: decimal
    | UnknownTransfer of TransferId

module DomainError =
    let code (error: DomainError) =
        match error with
        | AccountAlreadyOpened -> "account_already_opened"
        | AccountNotOpened -> "account_not_opened"
        | AccountIsFrozen -> "account_frozen"
        | AccountAlreadyFrozen -> "account_already_frozen"
        | AccountNotFrozen -> "account_not_frozen"
        | InvalidOwner -> "invalid_owner"
        | InvalidAmount _ -> "invalid_amount"
        | InsufficientFunds _ -> "insufficient_funds"
        | UnknownTransfer _ -> "unknown_transfer"

    let describe (error: DomainError) =
        match error with
        | AccountAlreadyOpened -> "the account is already opened"
        | AccountNotOpened -> "the account does not exist"
        | AccountIsFrozen -> "the account is frozen"
        | AccountAlreadyFrozen -> "the account is already frozen"
        | AccountNotFrozen -> "the account is not frozen"
        | InvalidOwner -> "the owner must not be empty"
        | InvalidAmount amount -> $"invalid amount {amount}: it must be positive with at most two decimal places"
        | InsufficientFunds(balance, requested) -> $"insufficient funds: balance {balance}, requested {requested}"
        | UnknownTransfer(TransferId id) -> $"unknown transfer {id}"

module Account =
    /// Nejvyšší částka jedné operace – chrání před překlepy o několik řádů.
    let MaxAmount = 1_000_000_000m

    let initial = NotOpened

    let private validateAmount amount =
        if amount > 0m && amount <= MaxAmount && Decimal.Round(amount, 2) = amount then
            Ok()
        else
            Error(InvalidAmount amount)

    let private ensureActive account =
        if account.Frozen then Error AccountIsFrozen else Ok()

    let private ensureFunds account amount =
        if account.Balance >= amount then
            Ok()
        else
            Error(InsufficientFunds(account.Balance, amount))

    /// Business pravidla: z příkazu a aktuálního stavu buď události, nebo chyba.
    let decide (command: AccountCommand) (state: AccountState) : Result<AccountEvent list, DomainError> =
        match state, command with
        | NotOpened, OpenAccount owner ->
            if String.IsNullOrWhiteSpace owner then
                Error InvalidOwner
            else
                Ok [ AccountOpened(owner.Trim()) ]
        | Opened _, OpenAccount _ -> Error AccountAlreadyOpened
        | NotOpened, _ -> Error AccountNotOpened

        | Opened account, Deposit amount ->
            result {
                do! validateAmount amount
                do! ensureActive account
                return [ MoneyDeposited amount ]
            }

        | Opened account, Withdraw amount ->
            result {
                do! validateAmount amount
                do! ensureActive account
                do! ensureFunds account amount
                return [ MoneyWithdrawn amount ]
            }

        // Příkazy převodu jsou idempotentní: saga je po pádu může zopakovat.
        | Opened account, DebitForTransfer(transferId, _, _) when account.Debits.ContainsKey transferId -> Ok []
        | Opened account, DebitForTransfer(transferId, target, amount) ->
            result {
                do! validateAmount amount
                do! ensureActive account
                do! ensureFunds account amount
                return [ TransferDebited(transferId, target, amount) ]
            }

        | Opened account, CreditFromTransfer(transferId, _, _) when account.Credited.Contains transferId -> Ok []
        | Opened account, CreditFromTransfer(transferId, source, amount) ->
            result {
                do! validateAmount amount
                do! ensureActive account
                return [ TransferCredited(transferId, source, amount) ]
            }

        // Kompenzace musí projít i na zmrazeném účtu – peníze se jen vracejí.
        | Opened account, RefundTransfer transferId when account.Refunded.Contains transferId -> Ok []
        | Opened account, RefundTransfer transferId ->
            match account.Debits.TryFind transferId with
            | Some amount -> Ok [ TransferRefunded(transferId, amount) ]
            | None -> Error(UnknownTransfer transferId)

        | Opened account, Freeze reason ->
            if account.Frozen then
                Error AccountAlreadyFrozen
            else
                Ok [ AccountFrozen reason ]
        | Opened account, Unfreeze ->
            if account.Frozen then
                Ok [ AccountUnfrozen ]
            else
                Error AccountNotFrozen

    /// Aplikace události na stav. Musí být totální – události jsou fakta z minulosti.
    let evolve (state: AccountState) (event: AccountEvent) : AccountState =
        match state, event with
        | NotOpened, AccountOpened owner ->
            Opened
                { Owner = owner
                  Balance = 0m
                  Frozen = false
                  Debits = Map.empty
                  Refunded = Set.empty
                  Credited = Set.empty }
        | NotOpened, _ -> state
        | Opened _, AccountOpened _ -> state
        | Opened account, MoneyDeposited amount ->
            Opened
                { account with
                    Balance = account.Balance + amount }
        | Opened account, MoneyWithdrawn amount ->
            Opened
                { account with
                    Balance = account.Balance - amount }
        | Opened account, TransferDebited(transferId, _, amount) ->
            Opened
                { account with
                    Balance = account.Balance - amount
                    Debits = account.Debits.Add(transferId, amount) }
        | Opened account, TransferCredited(transferId, _, amount) ->
            Opened
                { account with
                    Balance = account.Balance + amount
                    Credited = account.Credited.Add transferId }
        | Opened account, TransferRefunded(transferId, amount) ->
            Opened
                { account with
                    Balance = account.Balance + amount
                    Refunded = account.Refunded.Add transferId }
        | Opened account, AccountFrozen _ -> Opened { account with Frozen = true }
        | Opened account, AccountUnfrozen -> Opened { account with Frozen = false }

    let fold (events: AccountEvent seq) = Seq.fold evolve initial events

    let balance state =
        match state with
        | Opened account -> account.Balance
        | NotOpened -> 0m
