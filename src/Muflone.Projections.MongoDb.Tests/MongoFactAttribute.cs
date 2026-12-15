using MongoDB.Bson;
using MongoDB.Bson.Serialization;
using MongoDB.Bson.Serialization.Serializers;
using MongoDB.Driver;

namespace Muflone.Projections.MongoDb.Tests;

/// <summary>
/// A test that needs a real MongoDB, because what it checks is what the server does with an update.
/// Without <c>MUFLONE_TEST_MONGO_URL</c> it is reported as skipped, not passed.
/// </summary>
[AttributeUsage(AttributeTargets.Method)]
public sealed class MongoFactAttribute : FactAttribute
{
	public const string UrlVariable = "MUFLONE_TEST_MONGO_URL";

	public MongoFactAttribute()
	{
		if (string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable(UrlVariable)))
			Skip = $"{UrlVariable} is not set";
	}

	/// <summary>A fresh database per test, so tests do not see each other.</summary>
	public static IMongoDatabase CreateDatabase()
	{
		BsonSerializer.TryRegisterSerializer(new GuidSerializer(GuidRepresentation.Standard));
		var client = new MongoClient(Environment.GetEnvironmentVariable(UrlVariable));
		return client.GetDatabase($"projection-tests-{Guid.NewGuid():N}");
	}
}
