/**
 * What a bot keeps for itself, read and changed on its settings page. Read
 * again on each visit, since the bot writes it as it works.
 */
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { clearBotMemory, deleteBotMemoryFile, getBotMemory, putBotMemoryFile } from '@/api/botMemory';
import { retryUnlessClientError } from '@/api/errors';
import { queryKeys } from '@/lib/queryKeys';
import type { BotMemory, BotMemoryFile, BotMemoryOwner } from '@/types/botMemory';

export function useBotMemory(owner: BotMemoryOwner) {
  return useQuery({
    queryKey: queryKeys.botMemory.one(owner.botId),
    queryFn: ({ signal }) => getBotMemory(owner, signal),
    refetchOnMount: 'always',
    retry: retryUnlessClientError,
  });
}

/** Saves, deletes and clears; each shows in the list as it lands, over any
 *  read begun before it. */
export function useChangeBotMemory(owner: BotMemoryOwner) {
  const queryClient = useQueryClient();
  const queryKey = queryKeys.botMemory.one(owner.botId);
  const change = async (map: (memory: BotMemory) => BotMemory) => {
    await queryClient.cancelQueries({ queryKey });
    queryClient.setQueryData<BotMemory>(queryKey, (memory) => memory && map(memory));
  };
  const reread = () => { void queryClient.invalidateQueries({ queryKey }); };

  const save = useMutation({
    mutationFn: (file: BotMemoryFile) => putBotMemoryFile(owner, file),
    onSuccess: async (saved) => {
      await change((memory) => ({
        ...memory,
        files: memory.files.some((f) => f.key === saved.key)
          ? memory.files.map((f) => (f.key === saved.key ? saved : f))
          : [...memory.files, saved],
      }));
      // Its place in the order is the server's.
      reread();
    },
  });
  const remove = useMutation({
    mutationFn: (key: string) => deleteBotMemoryFile(owner, key),
    onSuccess: async (_data, key) => {
      await change((memory) => ({ ...memory, files: memory.files.filter((f) => f.key !== key) }));
      // The list lost the lines that linked to it.
      reread();
    },
  });
  const clear = useMutation({
    mutationFn: () => clearBotMemory(owner),
    onSuccess: async () => {
      await change(() => ({ files: [], truncated: false }));
      reread();
    },
  });
  return { save, remove, clear };
}
