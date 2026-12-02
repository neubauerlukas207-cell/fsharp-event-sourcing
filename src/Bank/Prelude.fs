namespace Bank

/// Výpočetní výraz pro Result – business pravidla se pak čtou shora dolů.
type ResultBuilder() =
    member _.Return(x) = Ok x
    member _.ReturnFrom(r: Result<_, _>) = r
    member _.Bind(r, f) = Result.bind f r
    member _.Zero() = Ok()

[<AutoOpen>]
module ResultBuilderInstance =
    let result = ResultBuilder()
