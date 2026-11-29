import sys
from app import create_app

app = create_app()

if __name__ == "__main__":
    print(sys.argv[0], int(sys.argv[1]))
    app.run(port=int(sys.argv[1]), debug=True)