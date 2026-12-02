module Bank.Api.Program

open System
open Microsoft.AspNetCore.Builder
open Microsoft.Extensions.Configuration
open Microsoft.Extensions.DependencyInjection
open Microsoft.Extensions.Hosting
open Microsoft.Extensions.Logging
open Giraffe
open Bank

let configureServices (services: IServiceCollection) = services.AddGiraffe() |> ignore

let configureApp (bank: BankApp.BankApp) (app: WebApplication) =
    app.UseGiraffeErrorHandler(Api.errorHandler) |> ignore
    app.UseGiraffe(Api.webApp bank)

/// Úložiště: `--data-dir <adresář>` (nebo BANK_DATA_DIR) = soubory JSON lines,
/// jinak vše jen v paměti.
let createBank (configuration: IConfiguration) =
    match
        configuration["data-dir"]
        |> Option.ofObj
        |> Option.orElse (configuration["BANK_DATA_DIR"] |> Option.ofObj)
    with
    | Some dir -> BankApp.fileBased dir, $"file store in {IO.Path.GetFullPath dir}"
    | None -> BankApp.inMemory (), "in-memory store"

[<EntryPoint>]
let main args =
    let builder = WebApplication.CreateBuilder(args)
    configureServices builder.Services
    let bank, storage = createBank builder.Configuration
    let app = builder.Build()
    configureApp bank app

    app.Lifetime.ApplicationStopped.Register(fun () -> (bank :> IDisposable).Dispose())
    |> ignore

    app.Logger.LogInformation("Bank API started with {Storage}", storage)
    app.Run()
    0
