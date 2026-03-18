export type JobStatus = 'QUEUED' | 'IN_PROGRESS' | 'COMPLETED' | 'FAILED' | 'DEAD';
export type JobPriority = 'HIGH' | 'MEDIUM' | 'LOW';

export interface Job {
  id: string;
  jobType: string;
  payload: string;
  priority: JobPriority;
  status: JobStatus;
  retryCount: number;
  maxRetries: number;
  idempotencyKey: string;
  correlationId?: string;
  scheduledAt?: string;
  createdAt: string;
  updatedAt: string;
  completedAt?: string;
  lastError?: string;
  failureReason?: string;
  nextRetryAt?: string;
  version?: number;
}

export interface JobRequest {
  jobType: string;
  payload: string;
  priority?: JobPriority;
  maxRetries?: number;
  idempotencyKey?: string;
  correlationId?: string;
  scheduledAt?: string;
}

export type JobResponse = Job;

/** Spring Data PageImpl JSON shape */
export interface PagedResponse<T> {
  content: T[];
  totalElements: number;
  totalPages: number;
  /** zero-based page number */
  number: number;
  size: number;
  last: boolean;
  first: boolean;
  empty: boolean;
}

/** RFC 7807 ProblemDetail */
export interface ProblemDetail {
  type?: string;
  title?: string;
  status?: number;
  detail?: string;
  instance?: string;
  [key: string]: unknown;
}

export interface JobFilters {
  status?: JobStatus;
  jobType?: string;
}
