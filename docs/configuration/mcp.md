# MCP Server

<!-- Jeremy to review -->
::: warning Removed in 6.0
`Polecat.AspNetCore`'s built-in MCP endpoint, `MapPolecatMcp()`, was removed in Polecat 6.0
([polecat#821](https://github.com/JasperFx/polecat/issues/821)). It had been `[Obsolete]` since 5.x.
:::

<!-- Jeremy to review -->
For a [Model Context Protocol](https://modelcontextprotocol.io/) (MCP) server over a Polecat store, use the
`Polecat.Mcp` package. It ships with CritterWatch, is built on the official ModelContextProtocol SDK, and its tools need
a CritterWatch license (`JasperFx:LicenseKey` in configuration).

```csharp
using Polecat.Mcp;

builder.Services.AddPolecatMcp();

var app = builder.Build();

app.MapPolecatMcpServer()
    .RequireAuthorization("AdminPolicy");
```

<!-- Jeremy to review -->
`MapPolecatMcpServer()` maps the same default route the built-in endpoint used, `/polecat/mcp`, and takes another route
as its argument. The tools expose your event store's schema, event types and events, so apply authorization to the
endpoint in production. The [migration guide](/migration-guide#mappolecatmcp-is-removed) covers moving an application
from `MapPolecatMcp()`.
