# NativeJsonNumberException

`Polecat.Exceptions.NativeJsonNumberException` in the `Polecat` package.

Polecat refused to save a number that SQL Server's native `json` type would change. The type keeps at most 38 digits,
counting the zeros after the decimal point of a small number, and given more it rounds with no error. So nothing from
`1E+38` upwards fits, and neither does a number below `1E-38`. `Number` is the number as the serializer wrote it, and
`Member` is the JSON key it was found under.

## What to do

- Write the member as a JSON string:
  `[JsonNumberHandling(JsonNumberHandling.WriteAsString | JsonNumberHandling.AllowReadingFromString)]`.
- Or keep JSON in `nvarchar(max)` with `StoreOptions.UseNativeJsonType = false`.

<AiSkillCallout covers="Polecat.Exceptions.NativeJsonNumberException" />
