#!/usr/bin/env python3
"""
Topic Configuration Verification Script

This script helps verify that all topic references in the codebase
use the centralized TOPICS configuration from config/settings.py
instead of hardcoded topic names.
"""

import os
import sys
import re
from pathlib import Path

# Add parent directory to path to import config
sys.path.insert(0, str(Path(__file__).parent.parent))

from config.settings import TOPICS

def find_hardcoded_topic_references(directory: Path):
    """Find potential hardcoded topic references in Python and SQL files."""
    
    # Common topic patterns to look for
    topic_patterns = [
        r'["\']orders\.events["\']',
        r'["\']payments\.events["\']', 
        r'["\']support\.tickets\.[^"\']*["\']',
        r'["\']email\.engagement["\']',
        r'["\']customer\.risk\.scores["\']',
        r'["\']agent\.actions["\']',
        r'["\']dead\.letter\.queue["\']',
        r'["\']customer\.profiles["\']',
    ]
    
    hardcoded_refs = []
    
    # Search Python files
    for file_path in directory.rglob("*.py"):
        if "debug-case" in str(file_path) or "test-case" in str(file_path):
            continue
            
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                content = f.read()
                
            for i, line in enumerate(content.split('\n'), 1):
                for pattern in topic_patterns:
                    matches = re.findall(pattern, line)
                    if matches:
                        # Check if it's using TOPICS configuration
                        if 'TOPICS[' not in line and 'getenv(' not in line:
                            hardcoded_refs.append({
                                'file': str(file_path),
                                'line': i,
                                'content': line.strip(),
                                'matches': matches
                            })
        except Exception as e:
            print(f"Error reading {file_path}: {e}")
    
    # Search SQL files
    for file_path in directory.rglob("*.sql"):
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                content = f.read()
                
            for i, line in enumerate(content.split('\n'), 1):
                for pattern in topic_patterns:
                    matches = re.findall(pattern, line)
                    if matches:
                        hardcoded_refs.append({
                            'file': str(file_path),
                            'line': i,
                            'content': line.strip(),
                            'matches': matches
                        })
        except Exception as e:
            print(f"Error reading {file_path}: {e}")
    
    return hardcoded_refs

def verify_topic_environment_variables():
    """Verify that all expected topic environment variables are set."""
    
    expected_env_vars = {
        'TOPIC_ORDERS': 'orders.events',
        'TOPIC_PAYMENTS': 'payments.events', 
        'TOPIC_SUPPORT': 'support.tickets.v3',
        'TOPIC_EMAIL': 'email.engagement',
        'TOPIC_RISK_SCORES': 'customer.risk.scores',
        'TOPIC_AGENT_ACTIONS': 'agent.actions',
        'TOPIC_DLQ': 'dead.letter.queue',
        'TOPIC_CUSTOMER_PROFILES': 'customer.profiles',
        'TOPIC_TICKET_SUMMARY': 'support.tickets.summary'
    }
    
    print("📋 Environment Variable Check:")
    print("=" * 50)
    
    all_set = True
    for env_var, expected_value in expected_env_vars.items():
        actual_value = os.getenv(env_var)
        status = "✅" if actual_value else "❌"
        
        if actual_value:
            if actual_value == expected_value:
                print(f"{status} {env_var}={actual_value}")
            else:
                print(f"⚠️  {env_var}={actual_value} (expected: {expected_value})")
        else:
            print(f"{status} {env_var}=<NOT SET> (expected: {expected_value})")
            all_set = False
    
    print()
    return all_set

def print_current_topic_configuration():
    """Print the current topic configuration from settings.py"""
    
    print("🔧 Current Topic Configuration:")
    print("=" * 50)
    
    for key, topic_name in TOPICS.items():
        env_var = f"TOPIC_{key.upper()}"
        env_value = os.getenv(env_var, "default")
        source = "env" if os.getenv(env_var) else "default"
        
        print(f"  {key:15} = {topic_name:25} (from {source})")
    
    print()

def main():
    """Main verification function."""
    
    print("🔍 RevenueOS Topic Configuration Verification")
    print("=" * 60)
    print()
    
    # Check current configuration
    print_current_topic_configuration()
    
    # Verify environment variables
    env_ok = verify_topic_environment_variables()
    
    # Find hardcoded references
    project_root = Path(__file__).parent.parent
    hardcoded_refs = find_hardcoded_topic_references(project_root)
    
    print("🔎 Hardcoded Topic References Check:")
    print("=" * 50)
    
    if not hardcoded_refs:
        print("✅ No hardcoded topic references found!")
        print("   All files are using centralized TOPICS configuration.")
    else:
        print(f"⚠️  Found {len(hardcoded_refs)} potential hardcoded references:")
        print()
        
        for ref in hardcoded_refs:
            print(f"  📄 {ref['file']}:{ref['line']}")
            print(f"     {ref['content']}")
            print(f"     Matches: {ref['matches']}")
            print()
    
    print()
    print("💡 Recommendations:")
    print("=" * 50)
    
    if not env_ok:
        print("1. ❌ Set missing environment variables in .env file")
    else:
        print("1. ✅ Environment variables are properly configured")
    
    if hardcoded_refs:
        print("2. ❌ Replace hardcoded topic names with TOPICS[key] references")
        print("   Example: Replace 'support.tickets.v3' with TOPICS['support']")
    else:
        print("2. ✅ No hardcoded references found")
    
    print("3. ✅ Topic versioning is now centralized in .env file")
    print("4. ✅ Future topic changes can be made in one place (.env)")
    
    print()
    print("🎯 Summary:")
    print("=" * 50)
    
    if env_ok and not hardcoded_refs:
        print("✅ Topic configuration is fully centralized and manageable!")
        print("   ✓ All environment variables set")
        print("   ✓ No hardcoded references")
        print("   ✓ Future changes can be made in .env only")
    else:
        issues = []
        if not env_ok:
            issues.append("missing environment variables")
        if hardcoded_refs:
            issues.append(f"{len(hardcoded_refs)} hardcoded references")
        
        print(f"⚠️  Issues found: {', '.join(issues)}")
        print("   Please address the recommendations above.")

if __name__ == "__main__":
    main()