#!/usr/bin/env python3
"""
Initialize the database dashboard with a default developer user.
Run this once to set up the initial admin user.
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from hybrid_db.query_history_store import register_user

def main():
    print("Initializing database dashboard...")

    # Create default developer user
    success, message = register_user("admin", "admin123", "developer")
    if success:
        print("✅ Default developer user created:")
        print("   Username: admin")
        print("   Password: admin123")
        print("   Role: developer")
        print("\nPlease change the password after first login!")
    else:
        print(f"❌ Failed to create user: {message}")

    # Create a sample normal user
    success2, message2 = register_user("user", "user123", "user")
    if success2:
        print("\n✅ Sample normal user created:")
        print("   Username: user")
        print("   Password: user123")
        print("   Role: user")
    else:
        print(f"❌ Failed to create sample user: {message2}")

if __name__ == "__main__":
    main()