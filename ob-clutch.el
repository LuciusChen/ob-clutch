;;; ob-clutch.el --- Org-Babel integration for clutch database client -*- lexical-binding: t; -*-

;; Copyright (C) 2025-2026 Lucius Chen
;; Author: Lucius Chen <chenyh572@gmail.com>
;; Maintainer: Lucius Chen <chenyh572@gmail.com>
;; Version: 0.2.2
;; Package-Requires: ((emacs "29.1") (clutch "0.7.2"))
;; Keywords: languages, data
;; URL: https://github.com/LuciusChen/ob-clutch
;; SPDX-License-Identifier: GPL-3.0-or-later

;; This file is part of ob-clutch.

;; ob-clutch is free software: you can redistribute it and/or modify
;; it under the terms of the GNU General Public License as published by
;; the Free Software Foundation, either version 3 of the License, or
;; (at your option) any later version.

;; ob-clutch is distributed in the hope that it will be useful,
;; but WITHOUT ANY WARRANTY; without even the implied warranty of
;; MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
;; GNU General Public License for more details.

;; You should have received a copy of the GNU General Public License
;; along with ob-clutch.  If not, see <https://www.gnu.org/licenses/>.

;;; Commentary:

;; Org-Babel backend for MySQL/PostgreSQL/SQLite/JDBC databases via clutch.
;;
;; Supported block types:
;;   #+begin_src mysql
;;   #+begin_src postgresql
;;   #+begin_src sqlite
;;
;; Optional generic block (supports all backends including JDBC):
;;   #+begin_src clutch :backend pg
;;   #+begin_src clutch :backend oracle
;;   #+begin_src clutch :backend sqlserver
;;
;; Header arguments:
;;   :connection                name from `clutch-connection-alist'
;;   :backend                   mysql|pg|postgresql|sqlite|oracle|sqlserver|...
;;   :host :port :user :password :database
;;   :ssh-host :tramp-default-directory
;;   :max-rows                  most data rows returned (default 1000)
;;   :async                     yes to run without blocking Emacs
;;
;; JDBC backends (oracle, sqlserver, db2, snowflake, redshift) require
;; clutch-db-jdbc.el to be loaded and clutch-jdbc-agent.jar to be available.
;; Use :connection to reference a pre-configured clutch-connection-alist entry,
;; or supply :host/:port/:user/:database inline.  Port defaults to the JDBC
;; driver default when omitted.

;;; Code:

(require 'ob)
(require 'org-table)
(require 'cl-lib)
(require 'clutch)
(require 'clutch-backend)

(defgroup ob-clutch nil
  "Org-Babel integration for clutch database backends."
  :group 'org-babel
  :prefix "ob-clutch-")

(define-obsolete-variable-alias 'org-babel-clutch-max-rows
  'ob-clutch-max-rows "0.2.0")

(defcustom ob-clutch-max-rows 1000
  "Default maximum number of data rows returned by `ob-clutch'.
Nil means unlimited.  A source block can override this with the
`:max-rows' header argument.  Each row costs a fraction of a
millisecond to insert into the Org buffer, so a few tens of thousands
of rows already make Emacs unresponsive for seconds."
  :type '(choice (const :tag "Unlimited" nil)
                 (natnum :tag "Rows"))
  :group 'ob-clutch)

(defvar org-babel-default-header-args:clutch '((:results . "table"))
  "Default header arguments for clutch source blocks.")

(defvar org-babel-default-header-args:mysql '((:results . "table"))
  "Default header arguments for mysql source blocks.")

(defvar org-babel-default-header-args:postgresql '((:results . "table"))
  "Default header arguments for postgresql source blocks.")

(defvar org-babel-default-header-args:sqlite '((:results . "table"))
  "Default header arguments for sqlite source blocks.")

(defconst ob-clutch--common-inline-param-keys
  '(:host :port :user :password :database :pass-entry
    :connect-timeout :read-idle-timeout)
  "Inline connection keys shared by networked backends.")

(defconst ob-clutch--transport-inline-param-keys
  '(:ssh-host :tramp-default-directory)
  "Supported inline transport connection keys.")

(defconst ob-clutch--backend-inline-param-keys
  '((mysql :tls :ssl-mode)
    (pg :schema :tls :sslmode :query-timeout)
    (jdbc :url :driver-class :sid :schema :catalog
          :manual-commit :query-timeout :rpc-timeout))
  "Backend-specific inline connection keys beyond the common networked set.")

(defconst org-babel-header-args:clutch
  (mapcar (lambda (key)
            (cons (intern (substring (symbol-name key) 1)) :any))
          (cl-remove-duplicates
           (append '(:connection :backend)
                   ob-clutch--common-inline-param-keys
                   ob-clutch--transport-inline-param-keys
                   (apply #'append
                          (mapcar #'cdr ob-clutch--backend-inline-param-keys))
                   '(:max-rows :async))
           :from-end t))
  "Clutch-specific header arguments for source blocks.")

(defvar ob-clutch--connection-cache (make-hash-table :test 'equal)
  "Cache of live DB connections keyed by backend+connection parameters.")

(defconst ob-clutch--numeric-header-keys
  '(:port :connect-timeout :read-idle-timeout :query-timeout :rpc-timeout)
  "Header arguments that should be coerced to natural numbers.")

(defconst ob-clutch--boolean-header-keys
  '(:tls :manual-commit)
  "Header arguments that should be coerced to booleans.")

(defun ob-clutch--parse-natnum (value key)
  "Return VALUE parsed as a natural number for header KEY."
  (cond
   ((natnump value) value)
   ((and (stringp value)
         (string-match-p "\\`[0-9]+\\'" value))
    (string-to-number value))
   (t
    (user-error "Invalid %s value: %S" key value))))

(defun ob-clutch--parse-boolean (value key)
  "Return VALUE normalized to a boolean for header KEY."
  (cond
   ((memq value '(t yes)) t)
   ((null value) nil)
   ((stringp value)
    (pcase (downcase value)
      ((or "yes" "true" "t") t)
      ((or "no" "false" "nil") nil)
      (_ (user-error "Invalid %s value: %S" key value))))
   (t
    (user-error "Invalid %s value: %S" key value))))

(defun ob-clutch--coerce-header-value (key value)
  "Return Babel header VALUE normalized for connection KEY."
  (cond
   ((memq key ob-clutch--numeric-header-keys)
    (ob-clutch--parse-natnum value key))
   ((memq key ob-clutch--boolean-header-keys)
    (ob-clutch--parse-boolean value key))
   (t value)))

(defun ob-clutch--inline-param-keys (backend)
  "Return supported inline connection keys for BACKEND."
  ;; Forward obsolete `:tramp' so Clutch can reject it with its own message.
  (let ((transport (append ob-clutch--transport-inline-param-keys '(:tramp))))
    (if (eq backend 'sqlite)
        (append '(:database :pass-entry) transport)
      (append ob-clutch--common-inline-param-keys
              (alist-get backend ob-clutch--backend-inline-param-keys
                         (alist-get 'jdbc ob-clutch--backend-inline-param-keys))
              transport))))

(defun ob-clutch--params-alist-to-plist (params keys)
  "Return Babel PARAMS as a plist containing only KEYS."
  (let (out)
    (dolist (key keys (nreverse out))
      (when-let* ((entry (assq key params)))
        (push key out)
        (push (ob-clutch--coerce-header-value key (cdr entry)) out)))))

(defun ob-clutch--max-rows (params)
  "Return the effective :max-rows limit for Babel PARAMS."
  (let ((value (cdr (assq :max-rows params))))
    (cond
     ((null value) ob-clutch-max-rows)
     ((and (stringp value) (string= (downcase value) "nil")) nil)
     (t (ob-clutch--parse-natnum value :max-rows)))))

(defun ob-clutch--limited-sql (conn sql max-rows)
  "Return SQL for CONN limited to one row more than MAX-ROWS.
The extra row shows that the result was cut.  SQL that does not select,
or has a row limit of its own, and a nil MAX-ROWS leave SQL unchanged."
  (if (and max-rows (clutch-db-sql-pageable-query-p sql))
      (clutch-db-build-paged-sql conn sql 0 (1+ max-rows))
    sql))

(defun ob-clutch--inline-params (params backend)
  "Build inline connection params from Babel PARAMS for BACKEND."
  (let ((conn-params (ob-clutch--params-alist-to-plist
                      params (ob-clutch--inline-param-keys backend))))
    (if (eq backend 'sqlite)
        (unless (plist-get conn-params :database)
          (user-error "Missing :database for sqlite block"))
      (unless (plist-get conn-params :user)
        (user-error "Missing :user (or use :connection)"))
      (when-let* ((default-port (alist-get backend '((mysql . 3306) (pg . 5432)))))
        (unless (or (plist-get conn-params :url)
                    (plist-get conn-params :host))
          (setq conn-params (plist-put conn-params :host "127.0.0.1")))
        (unless (plist-get conn-params :port)
          (setq conn-params (plist-put conn-params :port default-port)))))
    conn-params))

(defun ob-clutch--resolve-connection (params default-backend)
  "Return a Clutch connection plist from Babel PARAMS.
DEFAULT-BACKEND is used by language-specific executors."
  (if-let* ((conn-name (cdr (assq :connection params))))
      (let* ((plist (or (clutch-saved-connection-params conn-name)
                        (user-error "Unknown connection: %s" conn-name)))
             (backend (clutch-backend-normalize
                       (or (plist-get plist :backend) default-backend 'mysql))))
        (plist-put plist :backend backend))
    (let* ((backend-sym (or (cdr (assq :backend params)) default-backend))
           (backend (or (and backend-sym
                             (clutch-backend-normalize backend-sym))
                        (user-error
                         "Missing :backend for clutch block (or use :connection to reference a saved connection)")))
           (conn-params (ob-clutch--inline-params params backend)))
      (plist-put conn-params :backend backend))))

(defun ob-clutch--connect (params default-backend)
  "Get or create a cached Clutch connection for PARAMS using DEFAULT-BACKEND."
  (let* ((conn-params (ob-clutch--resolve-connection params default-backend))
         (sqlite-p (eq (plist-get conn-params :backend) 'sqlite))
         (conn-params (if sqlite-p
                          (clutch-prepare-connection-params
                           conn-params default-directory)
                        conn-params))
         (source-origin (file-remote-p default-directory))
         (key (format "%S:%S" conn-params source-origin))
         (cached (gethash key ob-clutch--connection-cache)))
    (if (and cached (clutch-db-live-p cached))
        cached
      ;; A dead connection may still hold an SSH or TRAMP forward.
      (when cached
        (clutch-close-connection cached))
      (let* ((prepared-params
              (if sqlite-p conn-params
                (clutch-prepare-connection-params conn-params default-directory)))
             (conn (clutch-open-connection prepared-params)))
        (puthash key conn ob-clutch--connection-cache)
        conn))))

(defun ob-clutch--format-value (val)
  "Format VAL for Org-Babel table output."
  (cond
   ((null val) "NULL")
   ((numberp val) val)           ; raw number for Org column alignment
   ((stringp val) val)
   ((listp val) (or (clutch-db-format-temporal val) (format "%S" val)))
   (t (format "%S" val))))

(defun ob-clutch--result-table (result max-rows)
  "Return the Org value for the `clutch-db-result' RESULT cut to MAX-ROWS."
  (let* ((columns (clutch-db-result-columns result))
         (rows (clutch-db-result-rows result))
         (cut (and max-rows (> (length rows) max-rows))))
    (if columns
        (let ((col-names (mapcar (lambda (c)
                                   (let ((name (plist-get c :name)))
                                     (if (stringp name) name (format "%s" name))))
                                 columns))
              (data (mapcar (lambda (row)
                              (mapcar #'ob-clutch--format-value row))
                            (if cut (cl-subseq rows 0 max-rows) rows))))
          (append (list col-names 'hline) data
                  (when cut
                    (list 'hline
                          (list (format "First %d rows shown, more follow"
                                        max-rows))))))
      (format "Affected rows: %s"
              (or (clutch-db-result-affected-rows result) 0)))))

;;;; Asynchronous blocks

(cl-defstruct (ob-clutch--job (:constructor ob-clutch--make-job))
  "A block executed with `:async yes' that has not finished."
  conn sql max-rows
  marker                                ; start of the source block
  id                                    ; text that tells its result apart
  result-params
  state)                                ; `queued' or `running'

(defvar ob-clutch--jobs nil
  "Unfinished jobs, oldest first.
A connection runs its jobs one at a time, since it refuses other work
while a statement runs.")

(defvar ob-clutch--job-counter 0
  "Number of jobs created, which numbers the next one.")

(defun ob-clutch--results-end (end)
  "Extend END past adjacent tables, write counts and error messages.
Babel recognizes only the first element of a result."
  (save-excursion
    (goto-char end)
    (while (looking-at-p (rx (* blank)
                             (or "|" ":results:" "#+begin_example"
                                 (seq (? ": ") (or "Affected rows: " "Error: ")))))
      ;; Raw output is plain text, so Babel may return point itself.
      (goto-char (max (line-beginning-position 2) (org-babel-result-end))))
    (point)))

(defun ob-clutch--insert-kept-result (value indent params)
  "Insert VALUE with INDENT and result PARAMS, preserving adjacent results."
  (unless (bolp) (insert "\n"))
  (let ((start (point)))
    (if (stringp value)
        (progn
          (insert value "\n")
          (save-restriction
            (narrow-to-region start (point))
            (unless (member "raw" params)
              (org-babel-examplify-region start (point-max)))
            (goto-char (point-max))
            (unless (bolp) (insert "\n"))
            (indent-rigidly start (point) indent))
          (goto-char start)
          (forward-line -1))
      (insert (orgtbl-to-orgtbl value nil) "\n")
      (goto-char start))
    ;; Babel can align earlier rows to an unindented placeholder.
    (when (org-at-table-p)
      (goto-char (org-table-begin))
      (indent-line-to indent)
      (org-table-align))))

(defun ob-clutch--job-show (job &optional value)
  "Replace JOB's intact placeholder with VALUE, or mark it running.
An edited row or one superseded by a newer run is left untouched.
Errors displaying a result must not block the next job."
  (when-let* ((buffer (marker-buffer (ob-clutch--job-marker job))))
    (with-current-buffer buffer
      (save-excursion
        (goto-char (ob-clutch--job-marker job))
        (let* ((indent (current-indentation))
               (params (ob-clutch--job-result-params job))
               (appendp (member "append" params))
               (keep (or appendp (member "prepend" params))))
          (when-let* ((start (org-babel-where-is-src-block-result))
                      (body (progn (goto-char start) (forward-line) (point)))
                      (first (org-babel-result-end))
                      (end (if keep (ob-clutch--results-end first) first))
                      (row (format "[ \t]*| *\\(Queued\\|Running\\) %s\\(?: *|\\)+"
                                   (regexp-quote (ob-clutch--job-id job))))
                      (slot (if (member "drawer" params)
                                (concat "[ \t]*:results:\n" row "\n[ \t]*:end:")
                              row))
                      ((re-search-forward (concat "^" slot "$") end t))
                      (beg (match-beginning 0))
                      (after (line-beginning-position 2))
                      ((or keep (and (= beg body) (>= after end)))))
            (condition-case err
                (cond
                 ((null value) (replace-match "Running" t t nil 1))
                 (keep
                  (goto-char (match-beginning 1))
                  ;; Babel appends after just the first element.  Move
                  ;; the intact placeholder with any enclosing drawer.
                  (when (and appendp (> end first) (< after end))
                    (transpose-regions beg after after end))
                  (delete-region (line-beginning-position) (line-beginning-position 2))
                  (ob-clutch--insert-kept-result value indent params))
                 (t
                  (goto-char (ob-clutch--job-marker job))
                  (org-babel-insert-result value params
                                           (org-babel-get-src-block-info 'light))))
              (error (message "ob-clutch: cannot show the result of %s: %s"
                              (ob-clutch--job-id job)
                              (error-message-string err))))))))))

(defun ob-clutch--job-start (job)
  "Start JOB's statement without blocking Emacs and return non-nil.
Return nil, starting nothing, when its backend cannot do that."
  (clutch-db-query-async
   (ob-clutch--job-conn job) (ob-clutch--job-sql job)
   (lambda (result error) (ob-clutch--job-finish job result error))))

(defun ob-clutch--start-next (conn)
  "Start the oldest job waiting for CONN, if any.
A job that fails to start shows the error and the job after it starts."
  (when-let* ((next (cl-find conn ob-clutch--jobs :key #'ob-clutch--job-conn)))
    (setf (ob-clutch--job-state next) 'running)
    (ob-clutch--job-show next)
    (condition-case err
        (ob-clutch--job-start next)
      (error (ob-clutch--job-finish next nil err)))))

(defun ob-clutch--job-finish (job result error)
  "Show RESULT, or ERROR when it is non-nil, for JOB and start the next job."
  (setq ob-clutch--jobs (delq job ob-clutch--jobs))
  (unwind-protect
      (ob-clutch--job-show
       job (if error
               (format "Error: %s" (error-message-string error))
             (ob-clutch--result-table result (ob-clutch--job-max-rows job))))
    (ob-clutch--start-next (ob-clutch--job-conn job))))

(defun ob-clutch--run-async (conn sql max-rows params)
  "Run SQL on CONN without blocking Emacs and return its placeholder result.
The block gets the real result when the statement finishes.  A statement
for a connection that an earlier block still uses waits for it, since the
connection refuses other work meanwhile.  A backend that cannot run SQL
without blocking returns the result at once.  MAX-ROWS limits the rows
and PARAMS are the block's header arguments."
  (let* ((waiting (cl-find conn ob-clutch--jobs :key #'ob-clutch--job-conn))
         (job (ob-clutch--make-job
               :state (if waiting 'queued 'running)
               :conn conn :sql sql :max-rows max-rows
               :marker (save-excursion
                         (goto-char (org-babel-where-is-src-block-head))
                         (point-marker))
               :id (format "ob-clutch-%d" (cl-incf ob-clutch--job-counter))
               :result-params (cdr (assq :result-params params)))))
    (if (or waiting (ob-clutch--job-start job))
        (progn
          (setq ob-clutch--jobs (append ob-clutch--jobs (list job)))
          (list (list (format "%s %s" (if waiting "Queued" "Running")
                              (ob-clutch--job-id job)))))
      (ob-clutch--result-table (clutch-db-query conn sql) max-rows))))

(defun ob-clutch-cancel-block-at-point ()
  "Cancel the asynchronous run of the source block at point.
A run that waits for the connection is dropped.  A running statement is
interrupted and its block shows the outcome when the server answers."
  (interactive)
  (let* ((head (or (org-babel-where-is-src-block-head)
                   (user-error "Not in a source block")))
         (job (or (cl-find-if
                   (lambda (job)
                     (let ((marker (ob-clutch--job-marker job)))
                       (and (eq (marker-buffer marker) (current-buffer))
                            (= marker head))))
                   ob-clutch--jobs :from-end t)
                  (user-error "No asynchronous run of this block"))))
    (if (eq (ob-clutch--job-state job) 'queued)
        (progn (setq ob-clutch--jobs (delq job ob-clutch--jobs))
               (ob-clutch--job-show job "Cancelled"))
      (unless (clutch-db-interrupt-query (ob-clutch--job-conn job))
        (user-error "This connection cannot interrupt a statement")))))

(defun ob-clutch--execute (body params default-backend)
  "Execute BODY with Babel PARAMS using DEFAULT-BACKEND."
  (let* ((max-rows (ob-clutch--max-rows params))
         (conn (ob-clutch--connect params default-backend))
         (sql (ob-clutch--limited-sql
               conn (org-babel-expand-body:generic body params) max-rows)))
    (if (ob-clutch--parse-boolean (cdr (assq :async params)) :async)
        (ob-clutch--run-async conn sql max-rows params)
      (ob-clutch--result-table (clutch-db-query conn sql) max-rows))))

(defun org-babel-execute:clutch (body params)
  "Execute a generic clutch BODY with Babel PARAMS."
  (ob-clutch--execute body params
                      (cdr (assq :backend params))))

(defun org-babel-execute:mysql (body params)
  "Execute a MySQL BODY with Babel PARAMS."
  (ob-clutch--execute body params 'mysql))

(defun org-babel-execute:postgresql (body params)
  "Execute a PostgreSQL BODY with Babel PARAMS."
  (ob-clutch--execute body params 'pg))

(defun org-babel-execute:sqlite (body params)
  "Execute a SQLite BODY with Babel PARAMS."
  (ob-clutch--execute body params 'sqlite))

;;;; Cleanup on exit

(defun ob-clutch--disconnect-all ()
  "Disconnect all cached ob-clutch connections and clear the cache."
  (maphash (lambda (_key conn)
             (condition-case nil
                 (clutch-close-connection conn)
               (error nil)))
           ob-clutch--connection-cache)
  (clrhash ob-clutch--connection-cache))

(add-hook 'kill-emacs-hook #'ob-clutch--disconnect-all)

(provide 'ob-clutch)
;;; ob-clutch.el ends here
