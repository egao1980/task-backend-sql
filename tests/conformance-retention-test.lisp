(in-package #:task-backend-sql/tests)

;;; task-protocol 0.4.0 tests/job-retention-test.lisp (REMOVE-JOB, PURGE-JOBS) on
;;; SQL-JOB-QUEUE, unchanged but for the in-memory journal test, which runs
;;; on a SQL-TASK-JOURNAL here.

(defun %finished (queue how &key (kind :render) resource-class (now 1000))
  "A job of KIND moved to the terminal state HOW (:completed, :failed or
   :canceled) at NOW. → its id."
  (let ((id (stack-task:submit-job queue kind :payload '(:big "data")
                                              :resource-class resource-class
                                              :now (- now 10))))
    (ecase how
      (:canceled (stack-task:cancel-job queue id :now now))
      ((:completed :failed)
       (let ((claimed (%claimed queue "w" :kinds (list kind) :now (- now 5))))
         (assert (equal id claimed))
         (stack-task:report-job-progress queue id "w" :phase :work :now (- now 3))
         (if (eq how :completed)
             (stack-task:complete-job queue id "w" :result '(:out "x") :now now)
             (stack-task:fail-job queue id "w" :error "broke" :now now)))))
    id))

(deftest remove-job-terminal-states
  (dolist (how '(:completed :failed :canceled))
    (let* ((q (%queue))
           (id (%finished q how))
           (other (stack-task:submit-job q :render :now 2000))
           (removed (stack-task:remove-job q id)))
      (ok (stack-task:job-p removed) "→ the job's last snapshot")
      (ok (eq how (stack-task:job-state removed)))
      (ok (typep (%catch (lambda () (stack-task:job-status q id)))
                 'stack-task:job-not-found)
          (format nil "~(~a~): job-status signals job-not-found" how))
      (ok (typep (%catch (lambda () (stack-task:job-events q id)))
                 'stack-task:job-not-found))
      (ok (equal (list other) (mapcar #'stack-task:job-id (stack-task:list-jobs q)))
          "list-jobs no longer lists it")
      (ok (null (stack-task:journal-events (stack-task:job-queue-journal q) id))
          "its events are gone from the journal")
      (ok (stack-task:journal-events (stack-task:job-queue-journal q) other)
          "other jobs keep theirs"))))

(deftest remove-job-refuses-live-jobs
  (let* ((q (%queue))
         (running (stack-task:submit-job q :render :now 1000))
         (queued (stack-task:submit-job q :render :now 1001)))
    (ok (equal running (%claimed q "w" :now 1002)) "FIFO: the first is claimed")
    (loop for (id state) in (list (list running :running) (list queued :queued))
          do (let* ((before (stack-task:job-events q id))
                    (c (%catch (lambda () (stack-task:remove-job q id)))))
               (ok (typep c 'stack-task:job-state-error))
               (when (typep c 'stack-task:job-state-error)
                 (ok (eq :remove (stack-task:job-state-error-operation c)))
                 (ok (eq state (stack-task:job-state-error-state c))))
               (ok (eq state (%state q id)) "nothing changed")
               (ok (= (length before) (length (stack-task:job-events q id))))))
    (ok (= 2 (length (stack-task:list-jobs q))))))

(deftest remove-job-continue-restart
  (let* ((q (%queue))
         (id (stack-task:submit-job q :render :now 1000)))
    (multiple-value-bind (value seen)
        (%call-handling 'stack-task:job-state-error
                        (lambda (c) (declare (ignore c)) (%invoke 'continue))
                        (lambda () (stack-task:remove-job q id)))
      (ok (null value) "CONTINUE: nothing removed → NIL")
      (ok (= 1 (length seen))))
    (ok (eq :queued (%state q id)))))

(deftest remove-job-unknown-id
  (let ((q (%queue)))
    (ok (typep (%catch (lambda () (stack-task:remove-job q "job-404")))
               'stack-task:job-not-found))
    (ok (eq :gone (%call-handling 'stack-task:job-not-found
                                  (lambda (c) (declare (ignore c)) (%invoke 'use-value :gone))
                                  (lambda () (stack-task:remove-job q "job-404")))))))

(deftest remove-job-ends-subscriptions
  (let* ((q (%queue))
         (id (%finished q :completed))
         (got '())
         (sub (stack-task:subscribe-job-events q id (lambda (e) (push e got)))))
    (ok (stack-task:job-subscription-active-p sub))
    (stack-task:remove-job q id)
    (ng (stack-task:job-subscription-active-p sub) "the subscription has ended")
    ;; unsubscribing an ended subscription stays a no-op
    (ok (eq sub (stack-task:unsubscribe-job-events q sub)))))

(deftest remove-job-keeps-class-usage
  (let* ((q (%queue '(:heap 2)))
         (done (%finished q :completed :resource-class :heap))
         (live (stack-task:submit-job q :render :resource-class :heap :now 2000)))
    (%claimed q "w" :now 2001)
    (ok (= 1 (stack-task:resource-class-usage q :heap)))
    (stack-task:remove-job q done)
    (ok (= 1 (stack-task:resource-class-usage q :heap)) "usage unchanged")
    (ok (eq :running (%state q live)))))

(deftest removed-ids-are-not-reused
  (let* ((q (%queue))
         (id (%finished q :completed)))
    (stack-task:remove-job q id)
    (let ((new (stack-task:submit-job q :render :now 3000)))
      (ok (string/= id new))
      (ok (equal '(1) (%event-seqs (stack-task:job-events q new)))
          "the new job's seqs start at 1"))))

(deftest purge-jobs-before
  (let* ((q (%queue))
         (old-done (%finished q :completed :now 1000))
         (old-failed (%finished q :failed :now 1100))
         (old-canceled (%finished q :canceled :now 1200))
         (new-done (%finished q :completed :now 5000))
         (queued (stack-task:submit-job q :render :now 100))
         (n (stack-task:purge-jobs q :before 2000)))
    (ok (= 3 n) "→ the count removed")
    (dolist (id (list old-done old-failed old-canceled))
      (ok (typep (%catch (lambda () (stack-task:job-status q id)))
                 'stack-task:job-not-found)))
    (ok (eq :completed (%state q new-done)) "finished after BEFORE: kept")
    (ok (eq :queued (%state q queued)) "a live job is never purged")))

(deftest purge-jobs-before-is-strict
  (let* ((q (%queue))
         (id (%finished q :completed :now 2000)))
    (ok (= 0 (stack-task:purge-jobs q :before 2000)))
    (ok (eq :completed (%state q id)))
    (ok (= 1 (stack-task:purge-jobs q :before 2001)))))

(deftest purge-jobs-filters
  (let* ((q (%queue))
         (done (%finished q :completed :kind :render :now 1000))
         (failed (%finished q :failed :kind :render :now 1000))
         (other (%finished q :completed :kind :index :now 1000)))
    (ok (= 1 (stack-task:purge-jobs q :before 2000 :state :failed)))
    (ok (typep (%catch (lambda () (stack-task:job-status q failed)))
               'stack-task:job-not-found))
    (ok (= 1 (stack-task:purge-jobs q :before 2000 :kind :index)))
    (ok (eq :completed (%state q done)))
    (ok (typep (%catch (lambda () (stack-task:job-status q other)))
               'stack-task:job-not-found))
    (ok (= 0 (stack-task:purge-jobs q :state :running))
        "a live state matches nothing")
    (ok (= 1 (stack-task:purge-jobs q :state '(:completed :canceled)))
        "no BEFORE: any finish time")
    (ok (null (stack-task:list-jobs q)))))

(deftest purge-jobs-keeps-class-usage
  (let ((q (%queue '(:heap 1))))
    (%finished q :completed :resource-class :heap :now 1000)
    (let ((live (stack-task:submit-job q :render :resource-class :heap :now 3000)))
      (%claimed q "w" :now 3001)
      (ok (= 1 (stack-task:purge-jobs q :before 4000)))
      (ok (= 1 (stack-task:resource-class-usage q :heap)))
      (ok (eq :running (%state q live))))))

(deftest delete-task-events-sql-journal
  (let ((j (task-backend-sql:make-sql-task-journal :connection (%connection))))
    (stack-task:append-event j (make-instance 'stack-task:task-started :task-id "a"))
    (stack-task:append-event j (make-instance 'stack-task:task-started :task-id "a"))
    (stack-task:append-event j (make-instance 'stack-task:task-started :task-id "b"))
    (ok (= 2 (stack-task:delete-task-events j "a")))
    (ok (null (stack-task:journal-events j "a")))
    (ok (equal '("b") (stack-task:journal-task-ids j)))
    (ok (= 0 (stack-task:delete-task-events j "a")) "idempotent")))

;;; SQL only

(deftest removed-newest-id-is-not-reused
  (let* ((path (uiop:tmpize-pathname (merge-pathnames "tbs-retention.db"
                                                      (uiop:temporary-directory))))
         (name (namestring path)))
    (unwind-protect
         (let* ((q (task-backend-sql:make-sql-job-queue :connection (%connection name)))
                (a (%finished q :completed :now 1000))
                (b (%finished q :failed :now 1100)))
           (stack-task:remove-job q b)
           (ok (= 1 (stack-task:purge-jobs q)))
           (ng (stack-task:list-jobs q) "the table is empty")
           (let ((c (stack-task:submit-job q :render :now 2000)))
             (ok (not (member c (list a b) :test #'equal)) "no id reused")
             (ok (equal '(1) (%event-seqs (stack-task:job-events q c)))))
           ;; a reopened queue continues after the high-water mark too
           (let* ((q2 (task-backend-sql:make-sql-job-queue :connection (%connection name)))
                  (d (stack-task:submit-job q2 :render :now 3000)))
             (ok (not (member d (list a b) :test #'equal)))
             (ok (= 2 (length (stack-task:list-jobs q2))))))
      (%close-test-connections)
      (uiop:delete-file-if-exists path))))

(deftest retention-revision-0003
  (let ((plist (task-backend-sql:queue-meta-revision-plist)))
    (ok (equal "0003" (getf plist :id)))
    (ok (equal task-backend-sql:+queue-revision-id+ (getf plist :down-revision)))
    (ok (search "task_queue_meta" (first (getf plist :upgrade-sql))))))
