import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { getReadingList, readingListKeys, removeReadingItem } from './api';

export function useReadingList() {
  return useQuery({ queryKey: readingListKeys.list(), queryFn: getReadingList, staleTime: 30_000 });
}

export function useRemoveReadingItem() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: removeReadingItem,
    onSettled: () => queryClient.invalidateQueries({ queryKey: readingListKeys.all }),
  });
}
