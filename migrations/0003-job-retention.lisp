;;;; sql-migrate revision 0003 — job retention (task-protocol 0.4.0)
;;;;
;;;; Down revision: 0002 (job queue). Upgrade creates task_queue_meta
;;;; (+queue-meta-ddl+), which keeps the submit_seq high-water mark so ids
;;;; are never reused after REMOVE-JOB / PURGE-JOBS; downgrade drops it.
;;;;
;;;; As with 0001 and 0002, MAKE-SQL-JOB-QUEUE / ENSURE-QUEUE-SCHEMA apply the
;;;; same DDL directly.

(in-package #:task-backend-sql)

(defparameter +revision-0003+
  (queue-meta-revision-plist))
