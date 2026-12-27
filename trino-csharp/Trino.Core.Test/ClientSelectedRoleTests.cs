namespace Trino.Core.Test;

[TestClass]
public class ClientSelectedRoleTests
{
    [TestMethod]
    public void ToString_RoleWithName_WrapsNameInBraces()
    {
        var role = new ClientSelectedRole(ClientSelectedRole.Type.ROLE, "admin");

        Assert.AreEqual("ROLE{admin}", role.ToString());
    }

    [TestMethod]
    [DataRow(ClientSelectedRole.Type.ALL, "ALL")]
    [DataRow(ClientSelectedRole.Type.NONE, "NONE")]
    public void ToString_NoRoleName_EmitsTypeOnly(ClientSelectedRole.Type type, string expected)
    {
        Assert.AreEqual(expected, new ClientSelectedRole(type).ToString());
        Assert.AreEqual(expected, new ClientSelectedRole(type, string.Empty).ToString());
    }

    [TestMethod]
    public void Equals_EmptyAndMissingRoleName_AreEqual()
    {
        var missing = new ClientSelectedRole(ClientSelectedRole.Type.ALL);
        var empty = new ClientSelectedRole(ClientSelectedRole.Type.ALL, string.Empty);

        Assert.AreEqual(missing, empty);
        Assert.AreEqual(missing.GetHashCode(), empty.GetHashCode());
    }
}
