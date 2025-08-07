BTEQ_COMMANDS = {
    '.LOGON': 'connection',
    '.LOGOFF': 'disconnection',
    '.IMPORT': 'data_import',
    '.EXPORT': 'data_export',
    '.IF': 'conditional',
    '.GOTO': 'jump',
    '.LABEL': 'label',
    '.RUN FILE': 'file_execution',
    '.QUIT': 'termination',
    '.SET': 'configuration',
    '.BEGIN': 'transaction_start',
    '.END': 'transaction_end',
    '.COMPILE': 'compilation',
    '.OS': 'system_command',
    '.WIDTH': 'output_formatting',
    '.SESSIONS': 'session_management',
    '.MAXERROR': 'error_handling',
    '.ERRORLEVEL': 'error_handling',
    '.REPEAT': 'loop_control',
    '.WHILE': 'loop_control',
    '.FOR': 'loop_control',
    '.REMARK': 'comment',
    '.REM': 'comment'
}

SQL_KEYWORDS = {
    'SELECT', 'INSERT', 'UPDATE', 'DELETE', 'CREATE', 'DROP', 
    'ALTER', 'MERGE', 'WITH', 'CALL', 'EXEC'
}

AIRFLOW_OPERATORS = {
    'sql': 'PostgresOperator',
    'python': 'PythonOperator',
    'shell': 'BashOperator',
    'data_movement': 'PythonOperator',
    'control_flow': 'BranchPythonOperator'
}
