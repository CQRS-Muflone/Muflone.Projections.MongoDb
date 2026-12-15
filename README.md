# Muflone.Projections.MongoDb

Read model projections for [Muflone](https://github.com/CQRS-Muflone/Muflone) on MongoDB.

Two events of the same aggregate, consumed off different queues, can reach a projection out of order.
This package keeps the document equal to the stream whatever the arrival order.

## How it works

Every write is logged in `{Collection}ProjectionLog` before it touches the document.

- If it is the most recent write logged for that document, it is applied as it is.
- If a newer one is already there, the document is **rebuilt** by replaying the log in revision order on a
  copy, and the copy replaces it.

The result is by construction that of the events applied in order, for any update: `$push`, arrays rewritten
whole, pipelines. A redelivered event produces the same log entry and is not applied twice. An event that
arrives before the document exists waits in the log, and the creation picks it up.

## Documents

Implement `Muflone.Persistence.IProjectionDocument` (from the `Muflone` package, which has no database
dependency, so documents can live in assemblies that must not see MongoDB):

```csharp
public class Cart : IProjectionDocument
{
    public Guid Id { get; set; }
    public DateTime UpdatedAt { get; set; }       // written by the persister
    public long ProjectionVersion { get; set; }   // written by the persister
    public DateTime RefoldedAt { get; set; }      // written on rebuild
    public List<CartLine> Lines { get; set; } = [];
}
```

A rebuild changes the content but not `ProjectionVersion` or `UpdatedAt`: whoever watches a document for
changes has to look at `RefoldedAt` too.

## Persisters

```csharp
public sealed class CartPersister(IMongoDatabase database, ILoggerFactory loggerFactory)
    : ProjectionPersister<Cart>(database, loggerFactory)
{
    public Task<bool> AddLine(Guid id, CartLine line, long revision, DateTime editDate, CancellationToken ct)
        => TryApply(id, revision, Builders<Cart>.Update.Push(x => x.Lines, line),
                    upsert: false, editDate, ct: ct);
}

services.AddScoped<IProjectionPersister<Cart>, CartPersister>();
```

`revision` is the event's revision in the aggregate stream, and `editDate` has to come from the event too: a
redelivery is recognised because it produces the same write.

The collection is named after the document type. What can be overridden:

| member | purpose |
|---|---|
| `UnprojectedFields` | fields written directly, not by events: a rebuild keeps them as they are |
| `RefoldQuietPeriod` / `RefoldMaxDelay` | rebuilds are batched while late writes keep coming (default 500 ms / 2 s); `Zero` rebuilds at once |
| `TryApplyComputed` + `ComputeUpdate` | a write computed by reading the document: its input is logged, and a rebuild recomputes it on the state at that revision |

`WhenRefoldedAsync(id)` waits for the booked rebuilds of a document, for tests that read right after writing.

## Compacting the log

The log is needed only while a late write can arrive. Register the worker in the process that projects:

```csharp
services.AddHostedService<ProjectionLogCompactionWorker<Cart>>();
```

Every hour it empties the log of the documents quiet for a day. The next write restarts the log from a
snapshot of the document.

## Requirements and limits

- MongoDB 4.2 or later (rebuilds use a pipeline update with `$replaceWith`).
- Guids stored as `GuidRepresentation.Standard`:
  `BsonSerializer.RegisterSerializer(new GuidSerializer(GuidRepresentation.Standard));`
- The writes of one document are serialised by an **in-memory** lock: the projections of a read model must
  run in a single process.

## Tests

The tests that need a real MongoDB run only when `MUFLONE_TEST_MONGO_URL` is set, and are reported as skipped
otherwise.

## License

MIT.
