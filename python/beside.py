code = r'''
# Python reads this file when it starts. `ferrorod run` puts it there, so that a session of PySpark with a master is one of ferrorod.
import importlib.util, os, sys, weakref

HERE = os.path.dirname(os.path.abspath(__file__))
PROGRAM = os.environ.get('FERROROD_PROGRAM')
# For each client, the numbers of the DataFrames that are gone and that it has not told yet.
GONE = weakref.WeakKeyDictionary()

def others():
    # Somebody else may have a file with this name too.
    kept = sys.path[:]
    mine = sys.modules.pop('sitecustomize', None)
    sys.path[:] = [p for p in sys.path if os.path.abspath(p or '.') != HERE]
    try: importlib.import_module('sitecustomize')
    except ImportError as e:
        if e.name != 'sitecustomize': raise
        if mine: sys.modules['sitecustomize'] = mine
    finally: sys.path[:] = kept

def cores_of(options):
    # How many parts rows have, on which rand(), sample() and the numbers of rows depend, comes from the master.
    import re
    given = str(options.get('spark.default.parallelism', ''))
    if given.isdigit() and int(given) > 0: return given
    master = options.get('spark.master', os.environ.get('MASTER', 'local[*]'))
    if master == 'local': return '1'
    m = re.fullmatch('local.([0-9]+)(,[ ]*[0-9]+)?]', master)
    return m.group(1) if m else None

class Server:
    # One for this process, and it ends with it: it waits for the end of its input.
    process = owner = None

    @classmethod
    def url(cls, options):
        import subprocess
        if cls.process is not None and cls.owner == os.getpid(): cls.alive()
        if cls.process is None or cls.owner != os.getpid():
            env = {k: v for k, v in os.environ.items() if k not in ('SPARK_REMOTE', 'SPARK_CONNECT_MODE_ENABLED')}
            env['PYTHONPATH'] = os.pathsep.join(p for p in env.get('PYTHONPATH', '').split(os.pathsep) if p and p != HERE)
            env.setdefault('PYSPARK_PYTHON', sys.executable)
            cores = cores_of(options)
            if cores: env['FERROROD_CORES'] = cores
            # Without `close_fds`, Python starts it without a fork. A program that has gRPC does not always survive one on a Mac.
            cls.process = subprocess.Popen([PROGRAM, 'beside'], stdin=subprocess.PIPE, stdout=subprocess.PIPE, env=env, close_fds=False)
            cls.owner = os.getpid()
            cls.port = cls.process.stdout.readline().decode().strip()
            if not cls.port.isdigit(): raise RuntimeError('ferrorod did not start')
        return 'sc://localhost:' + cls.port

    @classmethod
    def alive(cls, wait=0):
        # What the sessions knew is gone with it, so that a new one in its place would answer wrongly.
        import subprocess
        try: code = cls.process.wait(wait)
        except subprocess.TimeoutExpired: return
        raise RuntimeError('ferrorod ended while it worked (exit code %s). This is a mistake in ferrorod: the last thing it wrote says where.' % code)

    @classmethod
    def close(cls):
        if cls.process is None or cls.owner != os.getpid(): return
        cls.process.stdin.close(); cls.process.stdout.close(); cls.process.wait(); cls.process = None

class Context:
    # What tests ask of a SparkContext although they have no use for one.
    def __init__(self, session, options): self._session, self._options = session, options
    version = property(lambda self: self._session.version)
    appName = property(lambda self: self._options.get('spark.app.name', 'pyspark-shell'))
    master = property(lambda self: self._options.get('spark.master', 'local[*]'))
    def setLogLevel(self, level): pass
    def setJobGroup(self, *a, **k): pass
    def setJobDescription(self, *a): pass
    def setLocalProperty(self, *a): pass
    def stop(self): self._session.stop()
    def __getattr__(self, name):
        from pyspark.errors import PySparkAttributeError
        raise PySparkAttributeError('[UNSUPPORTED_FEATURE] ferrorod cannot do this yet: sparkContext.' + name + ', because there is no JVM')

def session_module(m):
    builder = m.SparkSession.Builder
    before = builder.getOrCreate
    builder._validate_startup_urls = lambda self: None
    def getOrCreate(self):
        if 'spark.remote' in self._options: return before(self)
        os.environ['SPARK_REMOTE'] = Server.url(self._options)
        options = dict(self._options)
        session = before(self)
        known = session.__dict__.setdefault('_ferrorod', {})
        known.update(options)
        return session
    builder.getOrCreate = getOrCreate

def connect_session_module(m):
    from pyspark.sql.session import SparkSession as Classic
    # Programs ask whether a session is a SparkSession.
    m.SparkSession = type('SparkSession', (m.SparkSession, Classic), {'__module__': m.__name__})
    m.SparkSession.sparkContext = property(lambda self: Context(self, self.__dict__.get('_ferrorod', {})))
    before = m.SparkSession.stop
    def stop(self):
        before(self)
        Server.close()
    m.SparkSession.stop = stop
    # PySpark closes the threads that all sessions share when a session is collected. That may happen in the middle of a question
    # of another session, which then waits forever or fails. The connection of a session closes itself.
    m.SparkSession.__del__ = lambda self: None
    def newSession(self):
        other = m.SparkSession(connection=self.client._builder if hasattr(self.client, '_builder') else os.environ['SPARK_REMOTE'])
        other.__dict__['_ferrorod'] = dict(self.__dict__.get('_ferrorod', {}))
        return other
    m.SparkSession.newSession = newSession

def dataframe_module(m):
    # With a JVM a mistake is found where it is made, and not when somebody wants the rows.
    kind = m.DataFrame
    before = kind.__init__
    # PySpark makes a copy of the types for everyone who asks. For the names, and to find a mistake, none is needed.
    own = '_schema' if hasattr(kind, '_schema') else 'schema'
    def init(self, plan, session):
        # `__new__` has called this already, and Python calls it again.
        if self.__dict__.get('_plan') is plan and self.__dict__.get('_session') is session: return
        before(self, plan, session)
        if type(plan).__name__ in ('LocalRelation', 'CachedLocalRelation', 'Range'): return
        try: getattr(self, own)
        except Exception as e:
            # A mistake in the rows is found when somebody wants them.
            from pyspark.errors import AnalysisException
            if isinstance(e, AnalysisException) and 'UNSUPPORTED_FEATURE' not in str(e): raise
    kind.__init__ = init
    if own == 'schema': return
    kind.columns = property(lambda self: [f.name for f in self._schema.fields])
    if '_cached_schema_serialized' not in before.__code__.co_names: return
    # The bytes from which copies are made are written when somebody wants the first copy.
    whole = kind.schema.fget
    def types(self):
        if self._cached_schema is None: self._cached_schema = self._session.client.schema(self._plan.to_proto(self._session.client))
        return self._cached_schema
    def schema(self):
        if self._cached_schema_serialized is None:
            from pyspark.serializers import CPickleSerializer
            try: self._cached_schema_serialized = CPickleSerializer().dumps(self._schema)
            except Exception: pass
        return whole(self)
    kind._schema, kind.schema = property(types), property(schema)

def plan_module(m):
    # The server keeps the views that a DataFrame was made from, with their rows, for as long as the program has the DataFrame.
    # It cannot see when that ends, so it is told.
    before = m.LogicalPlan.__reduce_ex__
    def reduce(self, protocol):
        # A copy has the same number, and nobody counts the copies: such a number stays.
        self._ferrorod_copied = True
        return before(self, protocol)
    def gone(self):
        if self.__dict__.get('_ferrorod_copied'): return
        for name in ('_root_plan_id', '_plan_id_with_rel'):
            number = self.__dict__.get(name)
            if number is not None:
                for numbers in list(GONE.values()): numbers.append(number)
    # Those that can name a view. What `sql()` returns is the last.
    for kind in (m.Read, m.SQL, m.CachedRelation):
        kind.__reduce_ex__ = reduce
        kind.__del__ = gone

    # A message that is given to the constructor of another one is written as bytes and read again, and then only 100 levels may be
    # nested, which a DataFrame of 50 steps has. Copied, they may be as many as the server takes.
    def command(self, session):
        cmd = m.proto.Command()
        at = cmd.checkpoint_command
        at.relation.CopyFrom(self._child.plan(session))
        at.local, at.eager = self._local, self._eager
        if getattr(self, '_storage_level', None) is not None: at.storage_level.CopyFrom(m.storage_level_to_proto(self._storage_level))
        return cmd
    m.Checkpoint.command = command
    def with_relations(self, root, session):
        if not self._references: return root
        plan = m.proto.Relation()
        plan.common.plan_id = self._plan_id_with_rel
        plan.with_relations.root.CopyFrom(root)
        for r in self._references: plan.with_relations.references.add().CopyFrom(r.plan(session))
        return plan
    if hasattr(m.LogicalPlan, '_with_relations'): m.LogicalPlan._with_relations = with_relations
    keep_messages(m)

def keep_messages(m):
    # A DataFrame of 50 steps is asked for its types after each one, and each time all steps before are written out again from Python.
    # A step never changes once it is made, so its message is kept. Those with rows of their own are not: they would be there many times.
    import weakref
    kept = weakref.WeakKeyDictionary()
    def keeping(before):
        def plan(self, session):
            mine = kept.get(self)
            if mine is not None and mine[0]() is session: return mine[1]
            made = before(self, session)
            if made.ByteSize() < 200000: kept[self] = (weakref.ref(session), made)
            return made
        return plan
    own = ('LocalRelation', 'CachedLocalRelation', 'CachedRelation', 'CachedRemoteRelation', 'LogicalPlan')
    for kind in list(vars(m).values()):
        if isinstance(kind, type) and issubclass(kind, m.LogicalPlan) and kind.__name__ not in own and 'plan' in vars(kind): kind.plan = keeping(kind.plan)

def errors_module(m):
    # PySpark notes for every column from which line of the program it comes, looks for IPython each time, and sends it all along with
    # each question. Nothing here says it to anybody.
    if hasattr(m, 'is_debugging_enabled'): m.is_debugging_enabled = lambda: False

def client_module(m):
    # PySpark asks a server that is gone for ten minutes. This one was started here and does not come back.
    patient = m.DefaultPolicy.can_retry
    def can_retry(self, e):
        if Server.process is not None and Server.owner == os.getpid() and patient(self, e): Server.alive(0.2)
        return patient(self, e)
    m.DefaultPolicy.can_retry = can_retry
    # The name of the client is text that every request has.
    def telling(before):
        def request(self, *a, **k):
            req = before(self, *a, **k)
            numbers, told = GONE.setdefault(self, []), []
            while numbers and len(told) < 5000: told.append(str(numbers.pop()))
            if told: req.client_type += ' ferrorod-gone:' + ','.join(told)
            return req
        return request
    for name in ('_execute_plan_request_with_metadata', '_analyze_plan_request_with_metadata'):
        setattr(m.SparkConnectClient, name, telling(getattr(m.SparkConnectClient, name)))

CHANGES = {'pyspark.errors.utils': errors_module, 'pyspark.sql.connect.plan': plan_module, 'pyspark.sql.connect.client.core': client_module, 'pyspark.sql.session': session_module, 'pyspark.sql.connect.session': connect_session_module, 'pyspark.sql.connect.dataframe': dataframe_module}

class Finder:
    # Changes a module right after it is loaded.
    @staticmethod
    def find_spec(name, path=None, target=None):
        change = CHANGES.pop(name, None)
        if change is None: return None
        spec = importlib.util.find_spec(name)
        if spec is None or spec.loader is None: return spec
        load = spec.loader.exec_module
        def exec_module(module):
            load(module)
            change(module)
        spec.loader.exec_module = exec_module
        return spec

others()
# A program that names a server of its own gets that one.
if PROGRAM and 'SPARK_REMOTE' not in os.environ:
    os.environ['SPARK_CONNECT_MODE_ENABLED'] = '1'
    sys.meta_path.insert(0, Finder)
'''
assert '"' not in code and '\\' not in code and '$' not in code
open('src/connect/beside.blood','w').write('''/// What `ferrorod run` lays beside a Python program, which has sessions with a master and knows nothing of a server.
///
/// It is Python, because it changes PySpark while that is loaded: python/beside.py writes this file.
namespace ferrorod

const BESIDE: str = "'''+code.strip('\n')+'''
"
''')
