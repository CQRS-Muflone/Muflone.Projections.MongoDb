using MongoDB.Bson.Serialization;
using MongoDB.Driver;
using Muflone.Persistence;
using System;
using Xunit;

namespace Muflone.Projections.MongoDb.Tests;

/// <summary>
/// The persister is generic over <see cref="IProjectionDocument" />, so <c>x =&gt; x.Id</c> enters the
/// expression tree as an <i>interface</i> member. If the driver rendered it as the property name instead
/// of <c>_id</c>, every filter by identity would stop matching - with no error, no log, just no results.
/// </summary>
public class ProjectionDocumentFilterRenderingTests
{
	[Theory]
	[InlineData("_id")]
	[InlineData("ProjectionVersion")]
	[InlineData("UpdatedAt")]
	[InlineData("RefoldedAt")]
	public void MembersReachedThroughTheInterfaceConstraint_RenderAsTheExpectedField(string expected)
	{
		var filter = expected switch
		{
			"_id" => Builders<TestDocument>.Filter.Exists(x => x.Id),
			"ProjectionVersion" => Builders<TestDocument>.Filter.Exists(x => x.ProjectionVersion),
			"UpdatedAt" => Builders<TestDocument>.Filter.Exists(x => x.UpdatedAt),
			_ => Builders<TestDocument>.Filter.Exists(x => x.RefoldedAt)
		};

		var rendered = filter.Render(new RenderArgs<TestDocument>(
			BsonSerializer.SerializerRegistry.GetSerializer<TestDocument>(),
			BsonSerializer.SerializerRegistry));

		Assert.Equal(expected, Assert.Single(rendered.Names));
	}

	private sealed class TestDocument : IProjectionDocument
	{
		public Guid Id { get; set; }
		public DateTime UpdatedAt { get; set; }
		public long ProjectionVersion { get; set; }
		public DateTime RefoldedAt { get; set; }
	}
}
