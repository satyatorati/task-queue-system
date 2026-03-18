import axios from 'axios';
import type { Job, JobFilters, JobRequest, JobResponse, PagedResponse } from './types';

const BASE_URL = import.meta.env.VITE_API_BASE_URL ?? '';

const client = axios.create({
  baseURL: BASE_URL,
  headers: {
    'Content-Type': 'application/json',
    'X-API-Key': 'dev-api-key-change-in-prod',
  },
});

const PAGE_SIZE = 20;

export async function submitJob(request: JobRequest): Promise<JobResponse> {
  const { data } = await client.post<JobResponse>('/api/v1/jobs', request);
  return data;
}

export async function getJob(id: string): Promise<Job> {
  const { data } = await client.get<Job>(`/api/v1/jobs/${id}`);
  return data;
}

export async function listJobs(
  filters: JobFilters = {},
  page = 0,
  size = PAGE_SIZE,
): Promise<PagedResponse<Job>> {
  const params: Record<string, string | number> = { page, size };
  if (filters.status) params['status'] = filters.status;
  if (filters.jobType) params['type'] = filters.jobType;
  const { data } = await client.get<PagedResponse<Job>>('/api/v1/jobs', { params });
  return data;
}

export async function cancelJob(id: string): Promise<JobResponse> {
  const { data } = await client.post<JobResponse>(`/api/v1/jobs/${id}/cancel`);
  return data;
}

export async function listDlq(page = 0, size = PAGE_SIZE): Promise<PagedResponse<Job>> {
  const { data } = await client.get<PagedResponse<Job>>('/api/v1/jobs/dlq', {
    params: { page, size },
  });
  return data;
}

export async function requeueJob(id: string): Promise<JobResponse> {
  const { data } = await client.post<JobResponse>(`/api/v1/jobs/${id}/requeue`);
  return data;
}

/** Extract a human-readable message from an Axios error (RFC 7807 or fallback). */
export function extractErrorMessage(error: unknown): string {
  if (axios.isAxiosError(error)) {
    const detail = error.response?.data?.detail as string | undefined;
    if (detail) return detail;
    const title = error.response?.data?.title as string | undefined;
    if (title) return title;
    if (error.message === 'Network Error') return 'Unable to reach server';
    return error.message;
  }
  if (error instanceof Error) return error.message;
  return 'An unexpected error occurred';
}
