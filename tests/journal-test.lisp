(in-package #:task-backend-sql/tests)

(defun %append-step (journal id)
  (stack-task:append-event
   journal (make-instance 'stack-task:step-completed
                          :task-id id :name "s" :result t :idempotency-key "k")))

(deftest delete-task-events-before-boundary
  (let* ((j (task-backend-sql:make-sql-task-journal
             :connection (%connection) :table "custom_events"))
         (task (stack-task:make-durable-task :id "a")))
    (loop repeat 5 do (%append-step j "a"))
    (%append-step j "b")
    (ok (signals (stack-task:delete-task-events-before j task 2.5) 'type-error))
    (ok (zerop (stack-task:delete-task-events-before j "missing" 4)))
    (ok (= 3 (stack-task:delete-task-events-before j task 4)))
    (ok (zerop (stack-task:delete-task-events-before j "a" 4)))
    (ok (equal '(4 5) (%event-seqs (stack-task:journal-events j task))))
    (ok (equal '(1) (%event-seqs (stack-task:journal-events j "b"))))
    (ok (= 6 (stack-task:event-seq (%append-step j "a"))))
    (ok (= 3 (stack-task:delete-task-events-before j "a" 7)))
    (ok (null (stack-task:journal-events j task)))
    (ok (= 1 (stack-task:event-seq (%append-step j "a"))))))

(deftest delete-task-events-before-concurrent
  (let ((j (task-backend-sql:make-sql-task-journal :connection (%connection)))
        (removed nil))
    (loop repeat 10 do (%append-step j "a"))
    (ok (null (%run-threads
               5 (lambda (i)
                   (if (zerop i)
                       (setf removed (stack-task:delete-task-events-before j "a" 10))
                       (loop repeat 25 do (%append-step j "a")))))))
    (ok (eql 9 removed))
    (ok (equal (%iota 101 10) (%event-seqs (stack-task:journal-events j "a"))))))
