using Trino.Core.Utils;

namespace Trino.Core;

/// <summary>
/// Supports Trino ClientSelectedRole header.
/// </summary>
public class ClientSelectedRole
{
    public enum Type
    {
        ROLE, ALL, NONE
    }

    public Type RoleType { get; }
    public string? Role { get; }

    public ClientSelectedRole(Type roleType, string? role = null)
    {
        RoleType = roleType.IsNullArgument("roletype");
        Role = string.IsNullOrEmpty(role) ? null : role;
    }

    public override bool Equals(object? o)
    {
        if (this == o)
        {
            return true;
        }
        if (o == null || GetType() != o.GetType())
        {
            return false;
        }
        var that = (ClientSelectedRole)o;
        return RoleType == that.RoleType && Role == that.Role;
    }

    public override int GetHashCode()
    {
        return RoleType.GetHashCode() ^ (Role?.GetHashCode() ?? 0);
    }

    public ClientSelectedRole Clone()
    {
        return new ClientSelectedRole(RoleType, Role);
    }

    /// <summary>
    /// Formats the role as the Trino server parses it from the role header: the type, followed by the role name in
    /// braces only when one is set.
    /// </summary>
    public override string ToString() => Role == null ? RoleType.ToString() : $"{RoleType}{{{Role}}}";
}
