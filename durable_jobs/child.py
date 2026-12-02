"""Child process: reads {"task","payload"} on stdin, prints the JSON result.
The supervisor can kill it, which an in-process task could not allow."""
import json
import sys
from .tasks import execute

if __name__ == '__main__':
    request = json.load(sys.stdin)
    print(json.dumps(execute(request['task'], request['payload'])))
