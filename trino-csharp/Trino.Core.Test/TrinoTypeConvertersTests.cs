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
}