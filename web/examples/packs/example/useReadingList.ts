import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { addReadingItem, getReadingList, removeReadingItem } from './api';
import { readingListKeys } from './keys';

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

export function useAddReadingItem() {
  const queryClient = useQueryClient();
  return useMutation({
    mutationFn: addReadingItem,
    onSuccess: () => queryClient.invalidateQueries({ queryKey: readingListKeys.all }),
  });
}
