using Proton.Drive.Sdk.Api.Files;
using Proton.Drive.Sdk.Cryptography;

namespace Proton.Drive.Sdk.Nodes.Download;

/// <summary>Reads verified ranges of a single revision while retaining at most one decrypted block.</summary>
internal sealed class RevisionRangeReader(
    ProtonDriveClient client,
    DownloadState state,
    BlockDto[] blocks,
    long[] blockStarts)
{
    private const int HashLength = 32;
    private const int MaximumBlockLength = 16 * 1024 * 1024;
    private const int MaximumReadLength = 256 * 1024;
    private int _cachedBlockIndex = -1;
    private byte[]? _cachedBlock;

    public long Length => blockStarts[^1];

    public static async ValueTask<RevisionRangeReader> CreateAsync(
        ProtonDriveClient client,
        RevisionUid uid,
        long queueToken,
        CancellationToken cancellationToken)
    {
        var state = await RevisionOperations.CreateDownloadStateAsync(client, uid, queueToken, cancellationToken).ConfigureAwait(false);
        CheckRevisionId(state.RevisionDto, uid);
        var authorKeys = await client.AccountKeyProvider.GetAuthorKeysAsync(state.RevisionDto.SignatureEmailAddress, cancellationToken).ConfigureAwait(false);
        var decrypted = client.Cryptography.Revision.DecryptExtendedAttributes(
            state.Secrets,
            state.RevisionDto.ExtendedAttributes,
            authorKeys,
            out var verified);
        if (!verified
            || !ExtendedAttributesReader.Read(decrypted).TryGetValueElseError(out var attributes, out _)
            || attributes?.Common is not { Size: long size, BlockSizes: { Count: > 0 } sizes })
        {
            throw new InvalidOperationException("This revision has no verified block sizes for streaming");
        }

        var blockStarts = new long[sizes.Count + 1];
        var blockSizes = state.RevisionDto.CreationTime.Year < 2025 ? sizes.OrderDescending().ToArray() : sizes;
        for (var i = 0; i < blockSizes.Count; i++)
        {
            if (blockSizes[i] is <= 0 or > MaximumBlockLength)
            {
                throw new DataIntegrityException("Invalid streaming block size");
            }

            blockStarts[i + 1] = checked(blockStarts[i] + blockSizes[i]);
        }

        if (blockStarts[^1] != size)
        {
            throw new DataIntegrityException("Streaming block sizes do not match the file size");
        }

        var blocks = new BlockDto[sizes.Count];
        var manifest = new List<ReadOnlyMemory<byte>>();
        if (state.RevisionDto.Thumbnails is { } thumbnails)
        {
            foreach (var hash in thumbnails.OrderBy(t => t.Type).Select(t => t.HashDigest))
            {
                if (hash.Length != HashLength)
                {
                    throw new DataIntegrityException("Invalid streaming thumbnail hash");
                }

                manifest.Add(hash);
            }
        }

        var page = state.RevisionDto.Blocks;
        var next = 0;
        while (next < blocks.Length)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (page.Count == 0 || page.Count > blocks.Length - next)
            {
                throw new DataIntegrityException("Invalid streaming block list");
            }

            foreach (var block in page.OrderBy(block => block.Index))
            {
                if (block.Index != next + 1 || block.HashDigest.Length != HashLength)
                {
                    throw new DataIntegrityException("Missing streaming block or hash");
                }

                blocks[next++] = block;
                manifest.Add(block.HashDigest);
            }

            if (next < blocks.Length)
            {
                page = await GetBlocksAsync(client, uid, next + 1, RevisionReader.DefaultBlockPageSize, cancellationToken).ConfigureAwait(false);
            }
        }

        if (client.Cryptography.Revision.VerifyRevisionManifest(state.Secrets, manifest.ToArray(), state.RevisionDto.ManifestSignature, authorKeys) is not null)
        {
            throw new DataIntegrityException("Could not verify the streaming manifest");
        }

        state.SetIsCompleted();
        return new RevisionRangeReader(client, state, blocks, blockStarts);
    }

    public async ValueTask<ReadOnlyMemory<byte>> ReadAsync(long offset, int length, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (offset >= Length)
        {
            return ReadOnlyMemory<byte>.Empty;
        }

        var index = Array.BinarySearch(blockStarts, offset);
        if (index < 0)
        {
            index = ~index - 1;
        }

        if (_cachedBlockIndex != index)
        {
            _cachedBlock = null;
            _cachedBlockIndex = -1;
            var verifiedBlock = await DownloadBlockAsync(index, cancellationToken).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            _cachedBlock = verifiedBlock;
            _cachedBlockIndex = index;
        }

        var block = _cachedBlock!;
        var localOffset = (int)(offset - blockStarts[index]);
        var count = Math.Min(Math.Min(length, MaximumReadLength), block.Length - localOffset);
        return block.AsMemory(localOffset, count);
    }

    private static async ValueTask<IReadOnlyList<BlockDto>> GetBlocksAsync(
        ProtonDriveClient client,
        RevisionUid uid,
        int firstBlock,
        int pageSize,
        CancellationToken cancellationToken)
    {
        var response = await client.Api.Files.GetRevisionAsync(
            uid.NodeUid.VolumeId, uid.NodeUid.LinkId, uid.RevisionId, firstBlock, pageSize, false, cancellationToken).ConfigureAwait(false);
        CheckRevisionId(response.Revision, uid);
        return response.Revision.Blocks;
    }

    private static void CheckRevisionId(RevisionDto revision, RevisionUid expected)
    {
        if (revision.Id != expected.RevisionId)
        {
            throw new DataIntegrityException("Unexpected streaming revision");
        }
    }

    private async ValueTask<byte[]> DownloadBlockAsync(int index, CancellationToken cancellationToken)
    {
        var block = blocks[index];
        var data = new byte[checked((int)(blockStarts[index + 1] - blockStarts[index]))];
        using var output = new MemoryStream(data, writable: true);

        await client.DownloadQueue.StartBlockQueueingAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await client.DownloadQueue.EnqueueBlockAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            client.DownloadQueue.FinishBlockQueueing();
        }

        try
        {
            var digest = await client.BlockDownloader.DownloadAsync(
                state.Uid,
                block.Index,
                block.BareUrl,
                block.Token,
                encryptedBlock => client.Cryptography.Revision.DecryptBlock(state.Secrets, encryptedBlock),
                output,
                RefreshAsync,
                cancellationToken).ConfigureAwait(false);
            if (output.Position != data.Length || !BlockDigest.Matches(digest.Span, block.HashDigest.Span))
            {
                throw new DataIntegrityException("Streaming block failed verification");
            }

            return data;
        }
        finally
        {
            client.DownloadQueue.DequeueBlocks(1);
        }

        async ValueTask<(string BareUrl, string Token)?> RefreshAsync(CancellationToken ct)
        {
            var page = await GetBlocksAsync(client, state.Uid, block.Index, 1, ct).ConfigureAwait(false);
            var refreshedBlock = page.FirstOrDefault(candidate => candidate.Index == block.Index);
            return refreshedBlock is null ? null : (refreshedBlock.BareUrl, refreshedBlock.Token);
        }
    }
}
