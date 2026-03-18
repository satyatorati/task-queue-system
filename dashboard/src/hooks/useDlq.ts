import { useQuery } from '@tanstack/react-query';
import { listDlq } from '../api/jobsApi';

export function useDlq(page = 0) {
  return useQuery({
    queryKey: ['dlq', page],
    queryFn: () => listDlq(page),
    refetchInterval: 10_000,
    placeholderData: (prev) => prev,
  });
}
