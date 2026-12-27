using System.Globalization;
using System.Numerics;
using Trino.Core.Types;
using Trino.Core.Utils;

namespace Trino.Core.Test;

[TestClass]
public class TrinoFunctionTests
{
    private sealed class TestFunction(string catalog, string functionName, IList<object> parameters)
        : TrinoFunction(catalog, functionName, parameters)
    {
        public string Statement => BuildFunctionStatement();
    }

    private static string Build(params object?[] parameters) => Build("test", parameters);

    private static string Build(string catalog, object?[] parameters) =>
        new TestFunction(catalog, "testFunc", parameters!).Statement;

    [TestMethod]
    public void NoParameters_EmitsEmptyArgumentList()
    {
        Assert.AreEqual("test.testFunc()", Build());
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    public void MissingCatalog_OmitsCatalogPrefix(string? catalog)
    {
        Assert.AreEqual("testFunc()", Build(catalog!, []));
    }

    [TestMethod]
    public void StringParameters_AreQuoted()
    {
        Assert.AreEqual("test.testFunc('a', 'b')", Build("a", "b"));
    }

    [TestMethod]
    public void StringParameter_EscapesSingleQuotes()
    {
        Assert.AreEqual("test.testFunc('it''s', '''); DROP TABLE t; --')", Build("it's", "'); DROP TABLE t; --"));
    }

    [TestMethod]
    public void NonNumericParameters_AreQuotedAsStrings()
    {
        Assert.AreEqual(
            "test.testFunc('a', '''', 'Monday', 'https://example.com/?q=''x''')",
            Build('a', '\'', DayOfWeek.Monday, new Uri("https://example.com/?q='x'")));
    }

    [TestMethod]
    public void NullParameters_EmitNull()
    {
        Assert.AreEqual("test.testFunc(NULL, NULL)", Build(null, DBNull.Value));
    }

    [TestMethod]
    public void IntegralParameters_AreNotQuoted()
    {
        Assert.AreEqual(
            "test.testFunc(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)",
            Build((sbyte)1, (byte)2, (short)3, (ushort)4, 5, 6U, 7L, 8UL, (nint)9, (nuint)10, new BigInteger(11)));
    }

    [TestMethod]
    public void FractionalParameters_AreNotQuoted()
    {
        Assert.AreEqual("test.testFunc(1.5, 2.5, 3.5, -0.6)", Build(1.5f, 2.5d, 3.5m, new TrinoBigDecimal("-0.6")));
    }

    [TestMethod]
    public void NonFiniteDoubleParameters_EmitFunctionCalls()
    {
        Assert.AreEqual(
            "test.testFunc(nan(), infinity(), -infinity())",
            Build(double.NaN, double.PositiveInfinity, double.NegativeInfinity));
    }

    [TestMethod]
    public void NonFiniteFloatParameters_EmitFunctionCallsCastToReal()
    {
        Assert.AreEqual(
            "test.testFunc(CAST(nan() AS real), CAST(infinity() AS real), CAST(-infinity() AS real))",
            Build(float.NaN, float.PositiveInfinity, float.NegativeInfinity));
    }

    [TestMethod]
    public void BooleanParameters_EmitBooleanLiterals()
    {
        Assert.AreEqual("test.testFunc(TRUE, FALSE)", Build(true, false));
    }

    [TestMethod]
    public void DateParameters_EmitTimestampLiterals()
    {
        Assert.AreEqual(
            "test.testFunc(timestamp '2025-04-03 00:00:00.000', timestamp '2025-04-03 12:30:45.123', "
            + "\"timestamp with time zone\" '2025-04-03 12:00:00.000 +01:00')",
            Build(
                new DateTime(2025, 4, 3),
                new DateTime(2025, 4, 3, 12, 30, 45, 123),
                new DateTimeOffset(2025, 4, 3, 12, 0, 0, TimeSpan.FromHours(1))));
    }

    [TestMethod]
    public void IntervalYearToMonthParameters_EmitIntervalLiterals()
    {
        Assert.AreEqual(
            "test.testFunc(INTERVAL '1-2' YEAR TO MONTH, INTERVAL '-1-2' YEAR TO MONTH)",
            Build(new TrinoIntervalYearToMonth(1, 2), new TrinoIntervalYearToMonth(-1, -2)));
    }

    [TestMethod]
    public void BinaryParameter_EmitsHexLiteral()
    {
        Assert.AreEqual("test.testFunc(X'00FF10')", Build(new byte[] { 0x00, 0xFF, 0x10 }));
    }

    [TestMethod]
    [DataRow("de-DE")]
    [DataRow("fi-FI")]
    [DataRow("th-TH")]
    [DataRow("ar-SA")]
    public void Parameters_AreFormattedIndependentlyOfCurrentCulture(string cultureName)
    {
        var original = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = new CultureInfo(cultureName);
        try
        {
            Assert.AreEqual(
                "test.testFunc(1.5, 2.5, 3.5, -1234567, timestamp '2025-04-03 12:30:45.000', "
                + "\"timestamp with time zone\" '2025-04-03 12:30:45.000 +01:00')",
                Build(
                    1.5f,
                    2.5d,
                    3.5m,
                    -1234567,
                    new DateTime(2025, 4, 3, 12, 30, 45),
                    new DateTimeOffset(2025, 4, 3, 12, 30, 45, TimeSpan.FromHours(1))));
        }
        finally
        {
            CultureInfo.CurrentCulture = original;
        }
    }
}
