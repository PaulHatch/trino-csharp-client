using System.Globalization;
using Trino.Core.Auth;
using Trino.Ado.Server;

namespace Trino.Core.Test;

[TestClass]
public class ConnectionStringTests
{
    [TestMethod]
    public void AllProperties()
    {
        const string host = "host.trino.com";
        const string port = "8080";
        const string enableSsl = "false";
        const string user = "test";
        const string source = "source";
        const string catalog = "catalog";
        const string schema = "schema";
        const string path = "path";
        const string timezone = "UTC";
        const string locale = "test";
        const string clientinfo = "test";
        const string clienttags = "one,two,three";
        const string clientrequesttimeout = "234324";
        const string compressionDisabled = "True";
        const string transactionid = "value";
        const string tracetoken = "tracetoken";
        const string extracredentials = "key:value,key2:value2";
        const string properties = "query_cache_enabled:false,min_hash_partition_count_for_write:100";
        const string resourceestimates = "test:value,test2:value2";
        const string preparedstatements = "test:test";

        const string scheme = "http";

        var connectionString =
            $"host={host};port={port};enableSsl={enableSsl};user={user};source={source};catalog={catalog};schema={schema};path={path};timezone={timezone};locale={locale};clientinfo={clientinfo};clienttags={clienttags};clientrequesttimeout={clientrequesttimeout};compressionDisabled={compressionDisabled};transactionid={transactionid};tracetoken={tracetoken};extracredentials={extracredentials};properties={properties};resourceestimates={resourceestimates};preparedstatements={preparedstatements}";

        var connection = new TrinoConnection();
        connection.ConnectionString = connectionString;
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Host, host);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Port.ToString(), port);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Scheme, scheme);
        Assert.AreEqual(connection.ConnectionSession.Properties.User, user);
        Assert.AreEqual(connection.ConnectionSession.Properties.Source, source);
        Assert.AreEqual(connection.ConnectionSession.Properties.Catalog, catalog);
        Assert.AreEqual(connection.ConnectionSession.Properties.Schema, schema);
        Assert.AreEqual(connection.ConnectionSession.Properties.Path, path);
        Assert.AreEqual(connection.ConnectionSession.Properties.TimeZone, timezone);
        Assert.AreEqual(connection.ConnectionSession.Properties.Locale, locale);
        Assert.AreEqual(connection.ConnectionSession.Properties.ClientInfo, clientinfo);
        CollectionAssert.AreEqual(connection.ConnectionSession.Properties.ClientTags.ToArray(), clienttags.Split(','));
        Assert.IsNotNull(connection.ConnectionSession.Properties.ClientRequestTimeout);
        Assert.AreEqual((int) connection.ConnectionSession.Properties.ClientRequestTimeout.Value.TotalSeconds,
            int.Parse(clientrequesttimeout));
        Assert.AreEqual(connection.ConnectionSession.Properties.CompressionDisabled, true);
        Assert.AreEqual(connection.ConnectionSession.Properties.TransactionId, transactionid);
        Assert.AreEqual(connection.ConnectionSession.Properties.TraceToken, tracetoken);
        CollectionAssert.AreEqual(connection.ConnectionSession.Properties.ExtraCredentials,
            extracredentials.Split(',').Select(x => x.Split(':')).ToDictionary(x => x[0], x => x[1]));
        CollectionAssert.AreEqual(connection.ConnectionSession.Properties.Properties,
            properties.Split(',').Select(x => x.Split(':')).ToDictionary(x => x[0], x => x[1]));
        CollectionAssert.AreEqual(connection.ConnectionSession.Properties.ResourceEstimates,
            resourceestimates.Split(',').Select(x => x.Split(':')).ToDictionary(x => x[0], x => x[1]));
        CollectionAssert.AreEqual(connection.ConnectionSession.Properties.PreparedStatements,
            preparedstatements.Split(',').Select(x => x.Split(':')).ToDictionary(x => x[0], x => x[1]));

        // verify the connection string can be regenerated
        Assert.IsNotNull(connection.ConnectionString);
    }

    [TestMethod]
    public void JwtAuth()
    {
        const string host = "host.trino.com";
        const string auth = "TrinoJWTAuth";
        const string token = "TESTTOKEN";
        const string defaultPort = "443";
        const string scheme = "https";

        var connectionString =
            $"host={host};auth={auth};AccessToken={token}";

        var connection = new TrinoConnection();
        connection.ConnectionString = connectionString;
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Host, host);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Port.ToString(), defaultPort);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Scheme, scheme);
        Assert.AreEqual(connection.ConnectionSession.Auth?.GetType().Name, auth,
            StringComparer.InvariantCultureIgnoreCase);
        Assert.AreEqual((connection.ConnectionSession.Auth as TrinoJwtAuth)?.AccessToken, token);

        // verify the connection string can be regenerated
        Assert.IsNotNull(connection.ConnectionString);
    }

    [TestMethod]
    public void ClientSecretAuth()
    {
        const string host = "host.trino.com";
        const string auth = "TrinoOauthCLIENTSecretAuth";
        const string clientid = "clientId";
        const string clientsecret = "clientSECret";
        const string scope = "54dfb96b-fb36-4b76-b65b-083ed2b0b058";
        const string defaultPort = "443";
        const string scheme = "https";
        const string tokenEndpoint =
            "https://login.microsoftonline.com/0a1a60c6-7a15-43ae-ae41-aee8f3fe68fd/oauth2/v2.0/authorize";

        var connectionString =
            $"host={host};auth={auth};ClientId={clientid};ClientSecret={clientsecret};SCOpe={scope};tokenendpoint={tokenEndpoint}";

        var connection = new TrinoConnection();
        connection.AdditionalAuthProvidersForConnectionString = [typeof(TrinoOauthClientSecretAuth)];
        connection.ConnectionString = connectionString;
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Host, host);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Port.ToString(), defaultPort);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Scheme, scheme);
        Assert.AreEqual(connection.ConnectionSession.Auth?.GetType().Name, auth,
            StringComparer.InvariantCultureIgnoreCase);
        Assert.AreEqual((connection.ConnectionSession.Auth as TrinoOauthClientSecretAuth)?.ClientId, clientid);
        Assert.AreEqual((connection.ConnectionSession.Auth as TrinoOauthClientSecretAuth)?.TokenEndpoint, tokenEndpoint);
        Assert.AreEqual((connection.ConnectionSession.Auth as TrinoOauthClientSecretAuth)?.Scope, scope);
        // client secret is not exposed

        // verify the connection string can be regenerated
        Assert.IsNotNull(connection.ConnectionString);
    }

    [TestMethod]
    public void LdapAuth()
    {
        const string host = "host.trino.com";
        const string auth = "LDAPAuth";
        const string user = "user";
        const string password = "password";
        const string defaultPort = "443";
        const string scheme = "https";

        var connectionString =
            $"host={host};auth={auth};user={user};password={password}";

        var connection = new TrinoConnection();
        connection.ConnectionString = connectionString;
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Host, host);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Port.ToString(), defaultPort);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Scheme, scheme);
        Assert.AreEqual(connection.ConnectionSession.Auth?.GetType().Name, auth,
            StringComparer.InvariantCultureIgnoreCase);
        Assert.AreEqual((connection.ConnectionSession.Auth as LdapAuth)?.User, user);
        Assert.AreEqual((connection.ConnectionSession.Auth as LdapAuth)?.Password, password);

        // verify the connection string can be regenerated
        Assert.IsNotNull(connection.ConnectionString);
    }

    [TestMethod]
    public void BasicAuth()
    {
        const string host = "host.trino.com";
        const string auth = "BasicAuth";
        const string user = "user";
        const string defaultPort = "443";
        const string scheme = "https";

        var connectionString =
            $"host={host};auth={auth};user={user}";

        var connection = new TrinoConnection();
        connection.ConnectionString = connectionString;
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Host, host);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Port.ToString(), defaultPort);
        Assert.AreEqual(connection.ConnectionSession.Properties.Server?.Scheme, scheme);
        Assert.AreEqual(connection.ConnectionSession.Auth?.GetType().Name, auth,
            StringComparer.InvariantCultureIgnoreCase);
        Assert.AreEqual((connection.ConnectionSession.Auth as BasicAuth)?.User, user);

        // verify the connection string can be regenerated
        Assert.IsNotNull(connection.ConnectionString);
    }

    [TestMethod]
    [DataRow("de-DE")]
    [DataRow("tr-TR")]
    public void ParsingDoesNotDependOnCurrentCulture(string cultureName)
    {
        var original = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = new CultureInfo(cultureName);
        try
        {
            var connection = new TrinoConnection
            {
                ConnectionString = "HOST=host.trino.com;PORT=8080;CLIENTINFO=info;ClientRequestTimeout=1.5",
            };
            var properties = connection.ConnectionSession.Properties;

            Assert.AreEqual(8080, properties.Server?.Port);
            Assert.AreEqual("info", properties.ClientInfo);
            Assert.AreEqual(TimeSpan.FromSeconds(1.5), properties.ClientRequestTimeout);
        }
        finally
        {
            CultureInfo.CurrentCulture = original;
        }
    }
}