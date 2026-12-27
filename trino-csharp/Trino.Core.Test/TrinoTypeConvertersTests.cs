using System.Globalization;
using Trino.Core.Types;
using Trino.Core.Utils;

namespace Trino.Core.Test;

[TestClass]
public class TrinoTypeConvertersTests
{
    [TestMethod]
    [DataRow("3-5", 3, 5)]
    [DataRow("0-5", 0, 5)]
    [DataRow("1-0", 1, 0)]
    [DataRow("0-0", 0, 0)]
    [DataRow("-3-5", -3, -5)]
    [DataRow("-0-5", 0, -5)]
    public void ConvertIntervalYearToMonth(string value, int expectedYears, int expectedMonths)
    {
        var result = TrinoTypeConverters.ConvertToTrinoTypeFromJson(value, "interval year to month");

        Assert.AreEqual(new TrinoIntervalYearToMonth(expectedYears, expectedMonths), result);
    }

    [TestMethod]
    [DataRow("3-5")]
    [DataRow("0-5")]
    [DataRow("-3-5")]
    [DataRow("-0-5")]
    public void IntervalYearToMonthRoundTripsToString(string value)
    {
        var result = TrinoTypeConverters.ConvertToTrinoTypeFromJson(value, "interval year to month");

        Assert.AreEqual(value, result!.ToString());
    }

    [TestMethod]
    public void GetClrTypeForIntervalYearToMonthMatchesConvertedValue()
    {
        var column = new Core.Model.StatementV1.TrinoColumn { Name = "c", Type = "interval year to month" };

        Assert.AreEqual(typeof(TrinoIntervalYearToMonth), TrinoTypeConverters.GetClrTypeFromTrinoType(column));
    }

    [TestMethod]
    [DataRow("+05:30", 5, 30)]
    [DataRow("-05:00", -5, 0)]
    [DataRow("-03:30", -3, -30)]
    [DataRow("-00:30", 0, -30)]
    [DataRow("UTC", 0, 0)]
    public void ConvertTimestampWithTimeZoneOffset(string zone, int expectedHours, int expectedMinutes)
    {
        var result = TrinoTypeConverters.ConvertToTrinoTypeFromJson(
            $"2025-04-03 12:30:45.123 {zone}", "timestamp(3) with time zone");

        Assert.AreEqual(
            new DateTimeOffset(2025, 4, 3, 12, 30, 45, 123, new TimeSpan(expectedHours, expectedMinutes, 0)),
            result);
        Assert.AreEqual(new TimeSpan(expectedHours, expectedMinutes, 0), ((DateTimeOffset)result!).Offset);
    }

    [TestMethod]
    [DataRow("2 01:02:03.456", false, 2, 1)]
    [DataRow("-2 01:02:03.456", true, 2, 1)]
    [DataRow("0 01:02:03.456", false, 0, 1)]
    [DataRow("-0 01:02:03.456", true, 0, 1)]
    public void ConvertIntervalDayToSecond(string value, bool negative, int days, int hours)
    {
        var magnitude = new TimeSpan(days, hours, 2, 3, 456);

        Assert.AreEqual(
            negative ? magnitude.Negate() : magnitude,
            TrinoTypeConverters.ConvertToTrinoTypeFromJson(value, "interval day to second"));
    }

    [TestMethod]
    [DataRow("NaN", double.NaN)]
    [DataRow("Infinity", double.PositiveInfinity)]
    [DataRow("-Infinity", double.NegativeInfinity)]
    public void ConvertNonFiniteDoubleAndReal(string value, double expected)
    {
        Assert.AreEqual(expected, TrinoTypeConverters.ConvertToTrinoTypeFromJson(value, "double"));
        Assert.AreEqual((float)expected, TrinoTypeConverters.ConvertToTrinoTypeFromJson(value, "real"));
    }

    // Thai uses a non-Gregorian calendar, German a decimal comma, Swedish a non-ASCII minus sign and Turkish a
    // dotless lowercase i.
    [TestMethod]
    [DataRow("th-TH")]
    [DataRow("de-DE")]
    [DataRow("sv-SE")]
    [DataRow("tr-TR")]
    public void ConversionDoesNotDependOnCurrentCulture(string cultureName)
    {
        var original = CultureInfo.CurrentCulture;
        CultureInfo.CurrentCulture = new CultureInfo(cultureName);
        try
        {
            Assert.AreEqual("x", Convert("x", "varchar(5)"));
            Assert.AreEqual(5, Convert(5L, "INTEGER"));
            Assert.AreEqual(1.5f, Convert("1.5", "real"));
            Assert.AreEqual(float.NegativeInfinity, Convert("-Infinity", "real"));
            Assert.AreEqual("-1234.05", Convert("-1234.05", "decimal(6,2)")!.ToString());
            Assert.AreEqual(new DateTime(2025, 4, 3), Convert("2025-04-03", "date"));
            Assert.AreEqual(new DateTime(2025, 4, 3, 12, 30, 45, 123), Convert("2025-04-03 12:30:45.123", "timestamp(3)"));
            Assert.AreEqual(
                new DateTimeOffset(2025, 4, 3, 12, 30, 45, 123, TimeSpan.FromHours(-5)),
                Convert("2025-04-03 12:30:45.123 -05:00", "timestamp(3) with time zone"));
            Assert.AreEqual(new TimeSpan(2, 1, 2, 3, 456), Convert("2 01:02:03.456", "interval day to second"));
            Assert.AreEqual(new TrinoIntervalYearToMonth(-3, -5), Convert("-3-5", "interval year to month"));
        }
        finally
        {
            CultureInfo.CurrentCulture = original;
        }

        static object? Convert(object value, string type) => TrinoTypeConverters.ConvertToTrinoTypeFromJson(value, type);
    }
}