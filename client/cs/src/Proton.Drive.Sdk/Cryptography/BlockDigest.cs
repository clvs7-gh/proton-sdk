using System.Security.Cryptography;

namespace Proton.Drive.Sdk.Cryptography;

internal static class BlockDigest
{
    public static bool Matches(ReadOnlySpan<byte> actual, ReadOnlySpan<byte> expected)
    {
        return CryptographicOperations.FixedTimeEquals(actual, expected);
    }
}
